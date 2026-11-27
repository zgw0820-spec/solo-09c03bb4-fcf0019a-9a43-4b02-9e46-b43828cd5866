#!/usr/bin/env python3
"""Demo: timestamp-paced replay with visible send intervals.

Streams ``GET /logs/replay?from_id=..&to_id=..&speed=..`` and stamps every
line with its local arrival time, then compares each measured inter-arrival
gap with the gap demanded by the log timestamps::

    expected_gap = (ts[i] - ts[i-1]) / speed

Against the bundled sample DB the retained rows are ~7 s of log time apart,
so at the default SPEED=10 they arrive roughly every 0.7 s -- clearly visible
in the output.

    BASE=http://127.0.0.1:8000 python scripts/demo_replay.py
    SPEED=5 N=6 python scripts/demo_replay.py
    FROM_ID=108010 TO_ID=108014 python scripts/demo_replay.py

Stdlib only so the compose ``replay-demo`` service can run it inside the
application image.
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

BASE = os.getenv("BASE", "http://127.0.0.1:8000").rstrip("/")
SPEED = float(os.getenv("SPEED", "10"))
N = int(os.getenv("N", "5"))
FROM_ID = os.getenv("FROM_ID")  # default: stats min_id
TO_ID = os.getenv("TO_ID")      # default: FROM_ID + N - 1


def wait_healthy(timeout: float = 60.0) -> dict:
    end = time.monotonic() + timeout
    last_exc = None
    while time.monotonic() < end:
        try:
            with urllib.request.urlopen(BASE + "/healthz", timeout=3) as resp:
                return json.loads(resp.read())
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(0.5)
    raise SystemExit(f"service not reachable at {BASE}: {last_exc}")


def get_json(path: str) -> dict:
    with urllib.request.urlopen(BASE + path, timeout=15) as resp:
        return json.loads(resp.read())


def parse_ts(value: str) -> datetime:
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    dt = datetime.fromisoformat(text)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def main() -> int:
    health = wait_healthy()
    print(f"== target {BASE}  active_generation={health.get('active_generation')}")

    stats = get_json("/admin/stats")
    min_id = int(stats["min_id"])
    max_id = int(stats["max_id"])
    from_id = int(FROM_ID) if FROM_ID else min_id
    to_id = int(TO_ID) if TO_ID else min(from_id + N - 1, max_id)
    n = to_id - from_id + 1
    print(f"== replaying ids {from_id}..{to_id} ({n} rows), speed={SPEED:g}x")
    print("   (expected interval = log timestamp delta / speed)")

    url = f"{BASE}/logs/replay?from_id={from_id}&to_id={to_id}&speed={SPEED:g}"
    req = urllib.request.Request(url)
    started_wall = time.strftime("%H:%M:%S")
    t0 = time.monotonic()
    prev_arrival = None
    prev_ts = None
    gaps: list[tuple[float, float]] = []

    with urllib.request.urlopen(req, timeout=120) as resp:
        print(f"   response headers: "
              f"X-Replay-Snapshot-Max-Id={resp.headers.get('X-Replay-Snapshot-Max-Id')} "
              f"X-Replay-Total-Rows={resp.headers.get('X-Replay-Total-Rows')} "
              f"X-Replay-Accepted-Generation={resp.headers.get('X-Replay-Accepted-Generation')}")
        print(f"   first request at {started_wall}")
        while True:
            raw = resp.readline()
            if not raw:
                break
            line = raw.decode("utf-8").strip()
            if not line:
                continue
            arrival = time.monotonic() - t0
            obj = json.loads(line)
            ts = parse_ts(obj["ts"])
            if prev_ts is None:
                expected = 0.0
                actual = 0.0
                note = "first record sent immediately"
            else:
                expected = max(0.0, (ts - prev_ts).total_seconds()) / SPEED
                actual = arrival - prev_arrival  # type: ignore[operator]
                gaps.append((actual, expected))
                note = f"actual gap {actual:5.3f}s | expected {expected:5.3f}s"
            clock = datetime.now().strftime("%H:%M:%S.%f")[:-3]
            print(f"   +{arrival:6.3f}s ({clock}) id={obj['id']:<7} "
                  f"ts={obj['ts'][11:23]} {note}")
            prev_arrival = arrival
            prev_ts = ts

    if gaps:
        errs = [abs(a - e) for a, e in gaps if e > 0.02]
        mean_abs_err = sum(errs) / len(errs) if errs else 0.0
        total_actual = sum(a for a, _ in gaps)
        total_expected = sum(e for _, e in gaps)
        print("-" * 78)
        print(f"rows={len(gaps) + 1}  paced span actual={total_actual:.3f}s "
              f"expected={total_expected:.3f}s  mean_abs_interval_error={mean_abs_err:.3f}s")
        # Generous bound for a demo across containers / loaded CI hosts.
        if mean_abs_err > 0.25:
            print("WARN: intervals deviate from ts_delta/speed by more than 250ms on average",
                  file=sys.stderr)
            return 1
        print("OK: arrival intervals follow log-time delta / speed; "
              "a stalled send would only shift later rows, never burst-catch-up.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
