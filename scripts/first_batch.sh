#!/usr/bin/env bash
# 多工作进程首次并发补报 + 取数冒烟：
#   1) 等待 /healthz 通过（档案库就绪后才 ok）；
#   2) 并发提交首批合法补报（2026-07 修订1，模式日 1..30）并同时取数；
#   3) 校验全部请求成功、30 天入档、默认取数选用修订 1。
#
# 用法：scripts/first_batch.sh [base_url]
#   （默认 http://127.0.0.1:8000；配合 docker compose up --build -d 使用）
set -euo pipefail
BASE="${1:-http://127.0.0.1:8000}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

echo "== 等待档案库就绪（GET /healthz）=="
ready=0
for i in $(seq 1 120); do
  code="$(curl -sS -o "$WORK/health.json" -w '%{http_code}' "$BASE/healthz" || true)"
  if [ "$code" = "200" ]; then ready=1; break; fi
  sleep 0.5
done
cat "$WORK/health.json"; echo
if [ "$ready" != "1" ]; then
  echo "档案库未在 60 秒内就绪" >&2
  exit 1
fi

echo
echo "== 并发首批补报 + 取数 =="
python3 - "$BASE" "$WORK" <<'PY'
import json, sys, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor

base, work = sys.argv[1], sys.argv[2]

def http(method, path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")

def post_day(day):
    return (f"POST day {day}",) + http(
        "POST", "/api/v1/months/2026/7/batches",
        {"revision": 1, "records": [{"day": day, "rain_mm": (day * 5) % 19}]})

def get_daily(_):
    return ("GET daily",) + http(
        "GET", "/api/v1/daily?start=2026-07-01&end=2026-07-31")

with ThreadPoolExecutor(max_workers=12) as pool:    # 补报与取数同时进行：取数可在批次提交前返回已提交数据
    futures = [pool.submit(post_day, d) for d in range(1, 31)]
    futures += [pool.submit(get_daily, i) for i in range(8)]
    results = [f.result() for f in futures]

failures = [r for r in results if r[1] != 200]
print(f"并发请求 {len(results)} 个，失败 {len(failures)} 个")
for r in failures[:10]:
    print("  失败:", r[0], r[1], r[2])
if failures:
    sys.exit(1)

status, info = http("GET", "/api/v1/months/2026/7")
assert status == 200, (status, info)
rev1 = [x for x in info["revisions"] if x["revision"] == 1][0]
print("存档情况:", json.dumps(rev1, ensure_ascii=False))
assert rev1["days_reported"] == 30 and rev1["complete"], rev1

status, data = http("GET", "/api/v1/daily?start=2026-07-01&end=2026-07-31")
assert status == 200, (status, data)
month = data["months"][0]
print("默认取数:", json.dumps({k: month[k] for k in
      ("status", "revision", "days_reported", "month_total_mm")},
      ensure_ascii=False))
expected = sum((d * 5) % 19 for d in range(1, 31))
assert month["status"] == "ok" and month["revision"] == 1, month
assert month["month_total_mm"] == expected, (month["month_total_mm"], expected)
print("校验通过：30 天入档，默认取数用修订 1，月总量", expected, "mm")
PY
