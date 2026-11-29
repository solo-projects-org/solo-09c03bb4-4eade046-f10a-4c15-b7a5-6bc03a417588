"""SQLite 存储层：按（年, 月, 修订号）保存模式日量。

* 分批提交：同一（年, 月, 修订号）可跨多批补齐到 30 天，各修订相互独立；
* 同版同日异值 → 整批退回（单事务原子回滚），已存档数据不受影响；
* 同版同日同值 → 幂等接受，不重复计数；
* 范围查询在单个读事务内完成，一次查询看到同一已提交状态。

初始化（建目录、切 WAL、建表）与取数/写数分离：

* 初始化对已就绪的库只做只读探测，不再写锁，因此多进程共用档案库时，
  新进程可以在别的进程提交批次期间直接读已提交快照；
* 空库/半初始化库的建表放在单个 ``BEGIN IMMEDIATE`` 事务里，并针对
  ``database is locked`` 做退避重试。SQLite 的 ``PRAGMA journal_mode=WAL``
  在拿不到排他锁时会立刻返回 BUSY（不受 busy_timeout 约束），必须靠重试；
* 初始化进程中途退出时，另一个进程可以对同一卷重跑初始化：DDL 幂等、
  事务原子，未提交的半成品会被回滚/忽略；
* 进程内缓存"已就绪"，健康检查另做一次轻量只读探测。
"""
from __future__ import annotations

import logging
import os
import random
import sqlite3
import threading
import time
from datetime import date
from typing import Iterable

MODEL_DAYS = 30

_TABLE_NAMES = ("revisions", "model_days")

_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS revisions (
        year       INTEGER NOT NULL,
        month      INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
        revision   INTEGER NOT NULL CHECK (revision >= 1),
        created_at TEXT NOT NULL DEFAULT (datetime('now')),
        updated_at TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (year, month, revision)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS model_days (
        year     INTEGER NOT NULL,
        month    INTEGER NOT NULL,
        revision INTEGER NOT NULL,
        day      INTEGER NOT NULL CHECK (day BETWEEN 1 AND 30),
        rain_mm  INTEGER NOT NULL CHECK (rain_mm >= 0),
        PRIMARY KEY (year, month, revision, day),
        FOREIGN KEY (year, month, revision)
            REFERENCES revisions (year, month, revision)
    )
    """,
)

DEFAULT_INIT_TIMEOUT = 30.0   # 启动/首次连接初始化最长等待（秒）
DEFAULT_DB_TIMEOUT = 30.0     # 普通读写等锁上限（秒）
DEFAULT_HEALTH_TIMEOUT = 2.0  # /healthz 探测等锁上限（秒）

logger = logging.getLogger("rain.db")


class ConflictError(Exception):
    """同版同日异值冲突。conflicts: [{day, stored_rain_mm, submitted_rain_mm}]"""

    def __init__(self, conflicts: list[dict]):
        super().__init__(f"{len(conflicts)} 个同版同日异值冲突")
        self.conflicts = conflicts


class NotReadyError(RuntimeError):
    """档案库尚不可用（初始化失败/超时），调用方应回 503。"""


_init_lock = threading.Lock()
_ready: set[str] = set()


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return value if value >= 0 else default


def db_path() -> str:
    return os.environ.get("RAIN_DB_PATH", os.path.join("data", "rain.db"))


def _connect_raw(path: str, busy_timeout: float) -> sqlite3.Connection:
    """打开 autocommit 连接；不做任何建库/切模式动作。"""
    timeout = max(0.0, busy_timeout)
    conn = sqlite3.connect(path, timeout=timeout, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute(f"PRAGMA busy_timeout = {int(timeout * 1000)}")
    return conn


def _is_busy(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    message = str(exc).lower()
    return "locked" in message or "busy" in message


def _pause(deadline: float, attempt: int) -> bool:
    """退避等待；超过截止时间返回 False。"""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return False
    delay = min(0.25, 0.01 * (1.5 ** attempt))
    time.sleep(min(remaining, delay * (0.5 + random.random())))
    return True


def _rollback_quietly(conn: sqlite3.Connection) -> None:
    try:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
    except sqlite3.Error:
        pass


def _query_with_retry(conn: sqlite3.Connection, sql: str,
                      deadline: float) -> list[sqlite3.Row]:
    attempt = 0
    while True:
        try:
            return conn.execute(sql).fetchall()
        except sqlite3.OperationalError as exc:
            if not _is_busy(exc) or not _pause(deadline, attempt):
                raise
            attempt += 1


def _schema_present(conn: sqlite3.Connection, deadline: float) -> bool:
    """只读探测：两张表是否齐全。不做任何写/锁升级。"""
    rows = _query_with_retry(
        conn,
        "SELECT name FROM sqlite_master "
        "WHERE type='table' AND name IN ('revisions', 'model_days')",
        deadline,
    )
    names = {r["name"] for r in rows}
    return all(name in names for name in _TABLE_NAMES)


def _ensure_wal(conn: sqlite3.Connection, deadline: float,
                best_effort: bool = False) -> None:
    """确保 WAL；已是 WAL 时只读返回。

    best_effort=True 时，仅因并发写锁拿不到排他锁的情况只记警告——
    已有表结构的库即使在旧日志模式下也可先读已提交快照，不必卡住启动。
    """
    mode = str(_query_with_retry(conn, "PRAGMA journal_mode", deadline)[0][0]).lower()
    if mode == "wal":
        return
    attempt = 0
    while True:
        try:
            row = conn.execute("PRAGMA journal_mode = WAL").fetchone()
            if row is not None and str(row[0]).lower() == "wal":
                return
            current = "无返回" if row is None else str(row[0])
            raise sqlite3.OperationalError(
                f"无法切换到 WAL 日志模式（当前 {current}）")
        except sqlite3.OperationalError as exc:
            _rollback_quietly(conn)
            if best_effort and _is_busy(exc):
                # 有并发写时先按现有模式提供读；健康检查每次会再来试一次。
                logger.warning(
                    "档案库暂时无法切到 WAL（有并发写），先按已有模式使用: %s", exc)
                return
            if not _is_busy(exc) or not _pause(deadline, attempt):
                raise
            attempt += 1


def _create_schema(conn: sqlite3.Connection, deadline: float) -> None:
    """单事务建表；可被另一进程打断后复用，DDL 全部 IF NOT EXISTS。"""
    attempt = 0
    while True:
        try:
            conn.execute("BEGIN IMMEDIATE")
            for statement in _SCHEMA_STATEMENTS:
                conn.execute(statement)
            conn.execute("COMMIT")
            return
        except sqlite3.OperationalError as exc:
            _rollback_quietly(conn)
            if not _is_busy(exc) or not _pause(deadline, attempt):
                raise
            attempt += 1


def initialize(timeout: float | None = None) -> None:
    """初始化（或接管）档案库。幂等；失败抛 NotReadyError。

    timeout 为 None 时取环境变量 RAIN_INIT_TIMEOUT，默认 30 秒。
    多个进程同时初始化同一空卷时，靠 SQLite 事务与退避重试收敛；
    某个进程中途退出后，其余进程可在原卷上重跑本函数。
    """
    path = db_path()
    if path in _ready:
        return
    if timeout is None:
        timeout = _env_float("RAIN_INIT_TIMEOUT", DEFAULT_INIT_TIMEOUT)
    deadline = time.monotonic() + max(0.0, timeout)
    # 进程内串行化：锁等待也计入同一时间预算，避免健康探测被长初始化拖住。
    if not _init_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise NotReadyError("档案库初始化正在进行，等待超时")
    try:
        if path in _ready:
            return
        try:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        except OSError as exc:
            raise NotReadyError(f"无法创建档案库目录: {exc}") from exc

        # 连接自身的 busy_timeout 也不要超过初始化预算。
        conn_timeout = min(
            _env_float("RAIN_DB_TIMEOUT", DEFAULT_DB_TIMEOUT),
            max(0.0, deadline - time.monotonic()),
        )
        conn: sqlite3.Connection | None = None
        try:
            conn = _connect_raw(path, conn_timeout)
            # 已就绪的库：只读探测 + 只读查看日志模式，不申请写锁。
            # 这样新进程可在其他进程提交批次期间立即取数。
            if not _schema_present(conn, deadline):
                _ensure_wal(conn, deadline)
                _create_schema(conn, deadline)
            else:
                _ensure_wal(conn, deadline, best_effort=True)  # 已是 WAL 时纯只读
        except NotReadyError:
            raise
        except (sqlite3.Error, OSError) as exc:
            raise NotReadyError(f"无法初始化档案库 {path}: {exc}") from exc
        finally:
            if conn is not None:
                conn.close()
        _ready.add(path)
        logger.info("档案库已就绪: %s", path)
    finally:
        _init_lock.release()


def is_ready(timeout: float | None = None) -> bool:
    """健康探测：未就绪时尝试一次短初始化，再做只读校验。

    只有表结构齐全且处于 WAL 模式才算就绪；若档案库已有表但日志模式
    尚未切到 WAL（例如启动时被别的写事务挡住），这里会再尝试一次切换，
    成功后健康检查才通过。
    """
    path = db_path()
    probe = (_env_float("RAIN_HEALTH_TIMEOUT", DEFAULT_HEALTH_TIMEOUT)
             if timeout is None else timeout)
    if path not in _ready:
        try:
            initialize(timeout=probe)
        except NotReadyError:
            return False
    conn: sqlite3.Connection | None = None
    try:
        conn = _connect_raw(path, probe)
        names = {r["name"] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if not all(name in names for name in _TABLE_NAMES):
            _ready.discard(path)  # 卷被替换/清空，允许下次重新初始化
            return False
        mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        if mode != "wal":
            deadline = time.monotonic() + max(0.0, probe)
            _ensure_wal(conn, deadline, best_effort=True)
            mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        return mode == "wal"
    except sqlite3.Error:
        return False
    finally:
        if conn is not None:
            conn.close()


def connect() -> sqlite3.Connection:
    """打开连接（autocommit，事务由本模块显式控制）。

    首次调用会初始化档案库；失败抛 NotReadyError（API 层转 503）。
    """
    initialize()
    return _connect_raw(
        db_path(), _env_float("RAIN_DB_TIMEOUT", DEFAULT_DB_TIMEOUT))


def submit_batch(
    year: int, month: int, revision: int, records: Iterable[tuple[int, int]]
) -> dict:
    """提交一批（模式日号, 雨量）。records 批内已去重；整批原子写入。

    同版同日异值 → 抛 ConflictError，事务回滚，原供数照常。
    """
    records = list(records)
    conn = connect()
    begun = False
    try:
        conn.execute("BEGIN IMMEDIATE")  # 写事务，保证检查与写入原子
        begun = True
        stored = {
            r["day"]: r["rain_mm"]
            for r in conn.execute(
                "SELECT day, rain_mm FROM model_days "
                "WHERE year=? AND month=? AND revision=?",
                (year, month, revision),
            )
        }
        conflicts = [
            {"day": d, "stored_rain_mm": stored[d], "submitted_rain_mm": v}
            for d, v in records
            if d in stored and stored[d] != v
        ]
        if conflicts:
            conn.execute("ROLLBACK")
            begun = False
            raise ConflictError(conflicts)
        conn.execute(
            "INSERT OR IGNORE INTO revisions (year, month, revision) VALUES (?, ?, ?)",
            (year, month, revision),
        )
        inserted = 0
        for d, v in records:
            if d not in stored:
                conn.execute(
                    "INSERT INTO model_days (year, month, revision, day, rain_mm) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (year, month, revision, d, v),
                )
                inserted += 1
        conn.execute(
            "UPDATE revisions SET updated_at = datetime('now') "
            "WHERE year=? AND month=? AND revision=?",
            (year, month, revision),
        )
        days_reported = conn.execute(
            "SELECT COUNT(*) AS c FROM model_days "
            "WHERE year=? AND month=? AND revision=?",
            (year, month, revision),
        ).fetchone()["c"]
        conn.execute("COMMIT")
        begun = False
    except ConflictError:
        raise
    except Exception:
        if begun:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
        raise
    finally:
        conn.close()

    present = set(stored) | {d for d, _ in records}
    return {
        "year": year,
        "month": month,
        "revision": revision,
        "inserted": inserted,
        "already_present": len(records) - inserted,
        "days_reported": days_reported,
        "complete": days_reported == MODEL_DAYS,
        "missing_days": [d for d in range(1, MODEL_DAYS + 1) if d not in present],
    }


def _fetch_month(conn: sqlite3.Connection, year: int, month: int,
                 revision: int | None) -> dict:
    """在已有事务内取一个（年, 月）的供数状态。"""
    rows = conn.execute(
        "SELECT revision, day, rain_mm FROM model_days "
        "WHERE year=? AND month=? ORDER BY revision, day",
        (year, month),
    ).fetchall()
    by_rev: dict[int, dict[int, int]] = {}
    for r in rows:
        by_rev.setdefault(r["revision"], {})[r["day"]] = r["rain_mm"]

    base = {"year": year, "month": month}
    if revision is not None:  # 凭修订号复取
        days = by_rev.get(revision)
        if days is None:
            return {**base, "status": "missing", "revision": revision,
                    "days_reported": 0,
                    "detail": f"修订 {revision} 无该月记录"}
        if len(days) < MODEL_DAYS:
            return {**base, "status": "incomplete", "revision": revision,
                    "days_reported": len(days),
                    "detail": f"修订 {revision} 仅报 {len(days)}/{MODEL_DAYS} 天，未补齐"}
        return {**base, "status": "ok", "revision": revision,
                "days_reported": MODEL_DAYS,
                "model_daily": [days[d] for d in range(1, MODEL_DAYS + 1)]}

    complete = [rev for rev, days in by_rev.items() if len(days) == MODEL_DAYS]
    if not complete:  # 缺报：无完整修订可取
        reported = max((len(d) for d in by_rev.values()), default=0)
        detail = "该月无任何记录" if not by_rev else "该月无完整修订（均未补齐 30 天）"
        return {**base, "status": "missing", "revision": None,
                "days_reported": reported, "detail": detail}
    rev = max(complete)  # 默认取最高的完整修订
    days = by_rev[rev]
    return {**base, "status": "ok", "revision": rev,
            "days_reported": MODEL_DAYS,
            "model_daily": [days[d] for d in range(1, MODEL_DAYS + 1)]}


def fetch_range(start: date, end: date, revision: int | None) -> list[dict]:
    """单个读事务内取回 [start, end] 覆盖的各月状态（同一已提交快照）。"""
    conn = connect()
    try:
        conn.execute("BEGIN")
        out = []
        y, m = start.year, start.month
        while (y, m) <= (end.year, end.month):
            out.append(_fetch_month(conn, y, m, revision))
            y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        conn.execute("COMMIT")
        return out
    finally:
        conn.close()


def month_revisions(year: int, month: int) -> list[dict]:
    """某月全部修订的存档情况。"""
    conn = connect()
    try:
        conn.execute("BEGIN")
        rows = conn.execute(
            "SELECT r.revision, r.created_at, r.updated_at, "
            "       COUNT(d.day) AS days_reported "
            "FROM revisions r "
            "LEFT JOIN model_days d "
            "  ON d.year=r.year AND d.month=r.month AND d.revision=r.revision "
            "WHERE r.year=? AND r.month=? "
            "GROUP BY r.revision ORDER BY r.revision",
            (year, month),
        ).fetchall()
        conn.execute("COMMIT")
        return [
            {
                "revision": r["revision"],
                "days_reported": r["days_reported"],
                "complete": r["days_reported"] == MODEL_DAYS,
                "created_at": r["created_at"],
                "updated_at": r["updated_at"],
            }
            for r in rows
        ]
    finally:
        conn.close()
