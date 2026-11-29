"""启动流程与多进程共用档案库的回归测试。

覆盖：
* 空卷上首批补报可入档（多进程同时初始化）；
* 初始化进程中途退出后，其余进程可在原卷上接着初始化；
* 已有库正在提交批次时，新进程可在提交前读已提交数据，旧修订仍可复取；
* 档案库不可用时 /healthz 返回 503。
"""
from __future__ import annotations

import multiprocessing as mp
import sqlite3
import time
from datetime import date

import pytest
from fastapi.testclient import TestClient


def _init_and_submit(args: tuple[str, int]) -> tuple[int, str]:
    path, day = args
    import os
    os.environ["RAIN_DB_PATH"] = path
    from app import db
    try:
        db.initialize()
        db.submit_batch(2026, 3, 1, [(day, day % 17)])
        return day, "ok"
    except Exception as exc:  # pragma: no cover - 失败时带回诊断
        return day, f"{type(exc).__name__}: {exc}"


def _init_only(path: str) -> str:
    import os
    os.environ["RAIN_DB_PATH"] = path
    from app import db
    try:
        db.initialize()
        return "ok"
    except Exception as exc:  # pragma: no cover
        return f"{type(exc).__name__}: {exc}"


def _crash_mid_init(path: str) -> None:
    """模拟初始化进程中途退出：切 WAL 后只建一张表，未提交即被杀死。"""
    conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("BEGIN IMMEDIATE")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS revisions (year INTEGER, month INTEGER, "
        "revision INTEGER, created_at TEXT, updated_at TEXT, "
        "PRIMARY KEY (year, month, revision))")
    # 不提交、不关闭，直接退出进程，留下未完成事务
    import os
    os._exit(0)


def _hold_write_transaction(path: str, ready: mp.Queue, release: mp.Event) -> None:
    """占住写锁：先提交一版数据，再开未提交事务写入新天，等放行后提交。"""
    conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("BEGIN IMMEDIATE")
    conn.execute(
        "INSERT OR IGNORE INTO revisions (year, month, revision) VALUES (2026, 3, 5)")
    conn.execute(
        "INSERT INTO model_days (year, month, revision, day, rain_mm) "
        "VALUES (2026, 3, 5, 1, 42)")
    conn.execute("COMMIT")
    # 第二批：开写事务但不提交
    conn.execute("BEGIN IMMEDIATE")
    conn.execute(
        "INSERT INTO model_days (year, month, revision, day, rain_mm) "
        "VALUES (2026, 3, 5, 2, 99)")
    ready.put("held")
    release.wait(timeout=30)
    conn.execute("COMMIT")
    conn.close()


@pytest.fixture()
def spawn_ctx():
    return mp.get_context("spawn")


def test_concurrent_init_on_empty_volume(spawn_ctx, tmp_path):
    """空卷上多进程同时初始化 + 首批补报：全部合法补报都应入档。"""
    path = str(tmp_path / "rain.db")
    with spawn_ctx.Pool(8) as pool:
        results = pool.map(_init_and_submit, [(path, d) for d in range(1, 9)])
    assert all(status == "ok" for _, status in results), results

    import os
    from app import db
    old = os.environ.get("RAIN_DB_PATH")
    os.environ["RAIN_DB_PATH"] = path
    db._ready.discard(path)
    try:
        conn = sqlite3.connect(path)
        rows = conn.execute(
            "SELECT day, rain_mm FROM model_days ORDER BY day").fetchall()
        conn.close()
        assert rows == [(d, d % 17) for d in range(1, 9)]
        assert db.is_ready()
        # 并发取数应正常返回同一份已提交状态
        months = db.fetch_range(date(2026, 3, 1), date(2026, 3, 31), None)
        assert months[0]["status"] == "missing"  # 仅 8 天，未补齐
        assert months[0]["days_reported"] == 8
        info = db.month_revisions(2026, 3)
        assert info[0]["revision"] == 1 and info[0]["days_reported"] == 8
    finally:
        if old is None:
            os.environ.pop("RAIN_DB_PATH", None)
        else:
            os.environ["RAIN_DB_PATH"] = old
        db._ready.discard(path)


def test_reinitialize_after_init_process_died(spawn_ctx, tmp_path):
    """初始化进程中途退出后，另一进程能在原卷上接着完成初始化。"""
    path = str(tmp_path / "rain.db")
    proc = spawn_ctx.Process(target=_crash_mid_init, args=(path,))
    proc.start()
    proc.join(timeout=30)
    assert proc.exitcode == 0

    proc2 = spawn_ctx.Process(target=_init_only, args=(path,))
    proc2.start()
    proc2.join(timeout=60)
    assert proc2.exitcode == 0

    conn = sqlite3.connect(path)
    try:
        names = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"revisions", "model_days"} <= names
        # 半成品事务里的数据不得可见
        assert conn.execute("SELECT COUNT(*) FROM model_days").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM revisions").fetchone()[0] == 0
    finally:
        conn.close()


def test_reader_sees_committed_snapshot_during_batch(spawn_ctx, tmp_path):
    """新进程在另一进程批次提交前，可按原规则读已提交数据。"""
    import os
    from app import db

    path = str(tmp_path / "rain.db")
    # 先由本进程建好库并提交修订 4（完整整月），供复取
    old = os.environ.get("RAIN_DB_PATH")
    os.environ["RAIN_DB_PATH"] = path
    db._ready.discard(path)
    try:
        db.initialize()
        db.submit_batch(2026, 3, 4, [(d, 1) for d in range(1, 31)])
        # 再模拟一个"新进程"读取：清空进程内就绪缓存，强制重新探测初始化
        db._ready.discard(path)

        ready = spawn_ctx.Queue()
        release = spawn_ctx.Event()
        proc = spawn_ctx.Process(
            target=_hold_write_transaction, args=(path, ready, release))
        proc.start()
        assert ready.get(timeout=30) == "held"

        # 对方正占着写锁、修订 5 的第 2 天尚未提交
        db._ready.discard(path)
        db.initialize()  # 已有库：只读探测，不应被写锁卡住
        months = db.fetch_range(date(2026, 3, 1), date(2026, 3, 31), None)
        assert months[0]["status"] == "ok" and months[0]["revision"] == 4
        old_rev = db.fetch_range(date(2026, 3, 1), date(2026, 3, 31), 4)
        assert old_rev[0]["revision"] == 4 and old_rev[0]["model_daily"] == [1] * 30
        # 修订 5 只有已提交的第 1 天可见（未补齐）
        rev5 = db.fetch_range(date(2026, 3, 1), date(2026, 3, 31), 5)
        assert rev5[0]["status"] == "incomplete" and rev5[0]["days_reported"] == 1
        assert db.is_ready()

        release.set()
        proc.join(timeout=30)
        assert proc.exitcode == 0
        # 提交后新批次可见
        db._ready.discard(path)
        rev5_after = db.fetch_range(date(2026, 3, 1), date(2026, 3, 31), 5)
        assert rev5_after[0]["days_reported"] == 2
    finally:
        release.set()
        proc.join(timeout=5)
        if old is None:
            os.environ.pop("RAIN_DB_PATH", None)
        else:
            os.environ["RAIN_DB_PATH"] = old
        db._ready.discard(path)


def test_healthz_fails_when_database_not_ready(tmp_path, monkeypatch):
    """档案库打不开时 /healthz 必须报 503，就绪后才报 ok。"""
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("x")
    bad_path = str(blocker / "rain.db")
    monkeypatch.setenv("RAIN_DB_PATH", bad_path)
    monkeypatch.setenv("RAIN_INIT_TIMEOUT", "0.2")
    monkeypatch.setenv("RAIN_HEALTH_TIMEOUT", "0.2")

    from app import db
    from app.main import app
    db._ready.discard(bad_path)
    with TestClient(app) as client:
        r = client.get("/healthz")
        assert r.status_code == 503
        assert r.json()["status"] == "unavailable"
        r = client.get("/api/v1/daily",
                       params={"start": "2026-03-01", "end": "2026-03-31"})
        assert r.status_code == 503
        r = client.post("/api/v1/months/2026/3/batches",
                        json={"revision": 1,
                              "records": [{"day": 1, "rain_mm": 3}]})
        assert r.status_code == 503
    db._ready.discard(bad_path)

    good_path = str(tmp_path / "good" / "rain.db")
    monkeypatch.setenv("RAIN_DB_PATH", good_path)
    db._ready.discard(good_path)
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        assert client.get("/healthz").json() == {"status": "ok"}
    db._ready.discard(good_path)


def test_first_valid_batch_on_empty_volume_over_http(tmp_path, monkeypatch):
    """空库首次收到的合法补报应能入档，随后取数正常。"""
    path = str(tmp_path / "fresh" / "rain.db")
    monkeypatch.setenv("RAIN_DB_PATH", path)
    from app import db
    from app.main import app
    db._ready.discard(path)
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        r = client.post(
            "/api/v1/months/2026/3/batches",
            json={"revision": 1,
                  "records": [{"day": d, "rain_mm": d} for d in range(1, 31)]})
        assert r.status_code == 200, r.text
        assert r.json()["complete"] is True
        data = client.get("/api/v1/daily",
                          params={"start": "2026-03-01", "end": "2026-03-31"}).json()
        assert data["months"][0]["status"] == "ok"
        assert data["months"][0]["month_total_mm"] == sum(range(1, 31))
    db._ready.discard(path)
