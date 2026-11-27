#!/usr/bin/env python3
"""Stdlib-only version of the append-during-compaction demo.

Used by the ``demo`` compose service so no curl/jq/python-deps are needed in
the demo image beyond the application image itself.

    BASE=http://127.0.0.1:8000 python scripts/demo_requests.py
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE = os.getenv("BASE", "http://127.0.0.1:8000").rstrip("/")
DELAY_MS = int(os.getenv("DELAY_MS", "5000"))
N_APPEND = int(os.getenv("N_APPEND", "12"))


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict | str, dict]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            headers = {k.lower(): v for k, v in resp.headers.items()}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        headers = {k.lower(): v for k, v in exc.headers.items()}
        code = exc.code
    else:
        code = resp.status
    try:
        return code, json.loads(raw), headers
    except (ValueError, TypeError):
        return code, raw.decode(), headers


def wait_phase(cid: str, phase: str, timeout: float = 10.0) -> dict:
    end = time.monotonic() + timeout
    last = {}
    while time.monotonic() < end:
        _, last, _ = call("GET", f"/admin/compactions/{cid}")
        if last.get("phase") == phase or last.get("status") != "running":
            return last
        time.sleep(0.1)
    return last


def wait_done(cid: str, timeout: float = 60.0) -> dict:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        _, job, _ = call("GET", f"/admin/compactions/{cid}")
        if job.get("status") != "running":
            return job
        time.sleep(0.2)
    raise RuntimeError("compaction timed out")


def main() -> int:
    print(f"== target {BASE}")
    for _ in range(50):
        try:
            code, h, _ = call("GET", "/healthz")
            if code == 200:
                print("health:", h)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.5)
    else:
        print("service not reachable", file=sys.stderr)
        return 2

    _, before, _ = call("GET", "/admin/stats")
    print("before:", json.dumps({
        k: before.get(k) for k in
        ("active_db", "row_count", "max_id", "freelist_pages", "main_file_bytes")
    }, ensure_ascii=False))

    _, r, _ = call("POST", "/logs", {"message": "before compaction", "gateway": "gw-demo"})
    print("pre-append id=", r["id"])

    _, started, _ = call("POST", "/admin/compact", {"live_delay_ms": DELAY_MS})
    cid = started["compaction_id"]
    print("compaction started:", cid)
    wait_phase(cid, "live_delay")
    print(">>> phase=live_delay; appending while compaction is in progress")

    ids = []
    for i in range(1, N_APPEND + 1):
        _, a, _ = call("POST", "/logs", {
            "message": f"append-during-compaction #{i}",
            "gateway": "gw-demo", "extra": {"i": i},
        })
        ids.append(a["id"])
        print(f"  append #{i:2d} -> id={a['id']} gen={a['generation']}")
        time.sleep(0.25)

    job = wait_done(cid)
    receipt_keys = (
        "status", "swapped", "reason", "old_generation_id", "new_generation_id",
        "size_before_bytes", "compacted_copy_bytes", "size_after_bytes",
        "delta_rows", "copy_seconds", "handoff_pause_seconds", "total_seconds",
    )
    print("receipt:", json.dumps({k: job.get(k) for k in receipt_keys},
                                 indent=2, ensure_ascii=False))

    lo, hi = ids[0], ids[-1]
    code, text, headers = call("GET", f"/logs/stream?from_id={lo}&to_id={hi}")
    rows = [json.loads(line) for line in text.splitlines() if line.strip()] \
        if isinstance(text, str) else []
    print(f"stream {lo}..{hi}: {len(rows)} rows "
          f"(x-db-generation={headers.get('x-db-generation')})")
    assert [r["id"] for r in rows] == ids, "streamed ids do not match acknowledged ids"
    print(f"OK: all {len(ids)} acknowledged writes are queryable after swap")

    _, gens, _ = call("GET", "/admin/generations")
    for g in gens["generations"]:
        print("generation:", g["generation_id"], g["status"],
              f"readers={g['readers']}", g["db_path"])

    _, after, _ = call("GET", "/admin/stats")
    print("after:", json.dumps({
        k: after.get(k) for k in
        ("active_db", "row_count", "max_id", "freelist_pages", "main_file_bytes")
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
