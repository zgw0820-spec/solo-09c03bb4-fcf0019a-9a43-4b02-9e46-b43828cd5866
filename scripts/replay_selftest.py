#!/usr/bin/env python3
"""Focused end-to-end tests for the timestamp-paced ``/logs/replay`` API.

Unlike ``scripts/selftest.py`` (compaction lifecycle), this builds a small
database with CONTROLLED timestamps and verifies:

  A. ordering is ``(ts, id)`` -- ts order may disagree with id order and
     equal timestamps break ties by id;
  B. pacing intervals equal ``ts_delta / speed`` over real HTTP;
  C. a simulated stalled send causes NO burst catch-up (generator-level);
  D. keyset pages are bounded and cover the range exactly once;
  E. parameter validation and aliases (GET query + POST JSON);
  F. during replay waits every generation has readers=0 (no lease held);
  G. compaction swap + appends during replay: no lost rows, no rows appended
     after acceptance mixed in, and the old generation is reclaimed while
     the replay is still running (proof no lease pins it).

It boots a REAL uvicorn subprocess.  Run:

    python scripts/replay_selftest.py
Exit 0 only if every check passes.
"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

# Must be set before importing app.config.
_TMP = Path(tempfile.mkdtemp(prefix="gc-replay-selftest-")).resolve()
_DATA = _TMP / "data"
_DATA.mkdir()
os.environ["DATA_DIR"] = str(_DATA)
os.environ["ENABLE_FAULT_INJECTION"] = "1"
os.environ["RECLAIM_DELETE_FILES"] = "true"

import httpx  # noqa: E402

from app.db import SCHEMA_SQL, connect  # noqa: E402
from app.replay import (  # noqa: E402
    ReplaySnapshot,
    fetch_replay_page,
    replay_ndjson,
    resolve_snapshot,
)
from app.runtime import runtime  # noqa: E402


class Checks:
    def __init__(self) -> None:
        self.passed = 0
        self.failures: list[str] = []

    def check(self, name: str, cond: bool, detail: str = "") -> None:
        if cond:
            self.passed += 1
            print(f"  \033[32mPASS\033[0m  {name}" + (f"  [{detail}]" if detail else ""))
        else:
            self.failures.append(name)
            print(f"  \033[31mFAIL\033[0m  {name}" + (f"  [{detail}]" if detail else ""))

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


# --------------------------------------------------------------------------- #
# Controlled dataset
# --------------------------------------------------------------------------- #
# Each tuple is (ts offset in seconds from T0, message).  The LIST ORDER is
# the insertion order, hence the id order; offsets deliberately disagree with
# ids and include equal-timestamp ties.
ROWS: list[tuple[float, str]] = [
    (0.6, "id1 ts+.6"),
    (0.0, "id2 ts+0 tie-a"),
    (0.0, "id3 ts+0 tie-b"),
    (1.8, "id4 ts+1.8"),
    (1.2, "id5 ts+1.2"),
    (1.2, "id6 ts+1.2 tie"),
]
# Extend with regular 0.5s-spaced rows (inserted in reverse to scramble ids).
_EXTRA_N = 18
for i in reversed(range(_EXTRA_N)):
    ROWS.append((3.0 + i * 0.5, f"extra-offset-{3.0 + i * 0.5:.1f}"))
N_ROWS = len(ROWS)  # 24


def build_controlled_db(path: Path) -> None:
    conn = connect(path)
    try:
        conn.executescript(SCHEMA_SQL)
        t0 = datetime(2026, 1, 15, 10, 0, 0, tzinfo=timezone.utc)
        for offset, msg in ROWS:
            ts = (t0 + timedelta(seconds=offset)).isoformat(timespec="microseconds")
            conn.execute(
                "INSERT INTO access_logs (ts, level, gateway, method, path, status,"
                " client_ip, latency_ms, request_id, message, extra_json)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (ts, "INFO", "gw-replay", "GET", "/v1/replay-check", 200,
                 "10.1.2.3", 7, f"req-{len(msg)}", msg, None),
            )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()


def expected_order() -> list[int]:
    """Ids ordered by (ts offset, id)."""
    indexed = [(offset, idx + 1) for idx, (offset, _msg) in enumerate(ROWS)]
    indexed.sort(key=lambda x: (x[0], x[1]))
    return [rid for _off, rid in indexed]


def expected_gaps() -> list[float]:
    ordered = sorted((offset, idx + 1) for idx, (offset, _) in enumerate(ROWS))
    return [ordered[i + 1][0] - ordered[i][0] for i in range(len(ordered) - 1)]


# --------------------------------------------------------------------------- #
# In-process checks (pacing / keyset)
# --------------------------------------------------------------------------- #
def inprocess_checks(ck: Checks) -> None:
    ck.section("A. keyset pages bounded, complete and correctly ordered")
    runtime.startup()
    snap = resolve_snapshot(1, N_ROWS)
    ck.check("snapshot watermark equals seeded row count",
             snap.watermark_id == N_ROWS and snap.total_rows == N_ROWS,
             f"watermark={snap.watermark_id} rows={snap.total_rows}")

    seen: list[int] = []
    cursor = None
    sizes: list[int] = []
    for _ in range(1000):
        page, cursor = fetch_replay_page(1, N_ROWS, 3, cursor)
        if not page:
            break
        sizes.append(len(page))
        seen.extend(r["id"] for r in page)
        if cursor is None:
            break
    ck.check("every page <= batch size", all(s <= 3 for s in sizes), f"sizes={sizes}")
    ck.check("keyset covers every id exactly once in (ts,id) order",
             seen == expected_order(),
             f"got={seen[:8]}...{seen[-4:]} n={len(seen)}")

    ck.section("B. stalled send does not cause burst catch-up (generator level)")

    async def anti_burst() -> tuple[float, float, float]:
        # Scripted pages: three rows 1.0s log-time apart, speed=10 -> 0.1s gaps.
        t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
        fake_rows = [
            {"id": 1, "ts": (t0 + timedelta(seconds=0)).isoformat(), "message": "a"},
            {"id": 2, "ts": (t0 + timedelta(seconds=1)).isoformat(), "message": "b"},
            {"id": 3, "ts": (t0 + timedelta(seconds=2)).isoformat(), "message": "c"},
        ]

        async def fake_fetcher(cursor):
            if cursor is None:
                return fake_rows[:2], ("ts2", 2)
            return fake_rows[2:], None

        snap3 = ReplaySnapshot(1, None, 3, 3, 3, "gen-fake")
        agen = replay_ndjson(snap3, speed=10.0, batch_size=2,
                             is_disconnected=None, page_fetcher=fake_fetcher)
        c1 = await agen.__anext__()
        assert json.loads(c1)["id"] == 1
        # Simulate a send that stays stuck for 0.8s BEFORE Starlette calls
        # __anext__ again (i.e. before the previous send completed).
        await asyncio.sleep(0.8)
        t = time.monotonic()
        c2 = await agen.__anext__()
        dt_after_stall = time.monotonic() - t
        t = time.monotonic()
        c3 = await agen.__anext__()
        dt_normal = time.monotonic() - t
        with __import__("contextlib").suppress(Exception):
            await agen.aclose()
        return dt_after_stall, dt_normal, 0.8

    dt_stall, dt_normal, stalled = asyncio.run(anti_burst())
    ck.check("first gap after an 0.8s send stall is still the full scaled gap (~0.1s)",
             0.06 <= dt_stall <= 0.35,
             f"wait_after_stall={dt_stall:.3f}s (stall={stalled}s); "
             "an absolute schedule would have emitted immediately")
    ck.check("following gap also stays full (no burst补发)",
             0.06 <= dt_normal <= 0.30, f"next_gap={dt_normal:.3f}s")

    ck.section("C. real StreamingResponse with a blocking ASGI send never burst-resends")

    async def asgi_blocked_send() -> list[float]:
        from fastapi.responses import StreamingResponse

        t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
        fake_rows = [
            {"id": i, "ts": (t0 + timedelta(seconds=i - 1)).isoformat(), "message": f"r{i}"}
            for i in range(1, 5)
        ]

        async def fake_fetcher(cursor):
            if cursor is None:
                return fake_rows, ("last", 4)
            return [], None

        snap4 = ReplaySnapshot(1, None, 4, 4, 4, "gen-fake")
        response = StreamingResponse(
            replay_ndjson(snap4, speed=10.0, batch_size=10,
                          is_disconnected=None, page_fetcher=fake_fetcher)
        )
        send_times: list[float] = []
        body_no = 0

        async def send(message: dict) -> None:
            nonlocal body_no
            if message["type"] == "http.response.body" and message.get("body"):
                body_no += 1
                if body_no == 2:
                    await asyncio.sleep(0.8)  # the actual socket send blocks
                send_times.append(time.monotonic())

        async def receive() -> dict:
            await asyncio.sleep(3600)
            return {"type": "http.disconnect"}

        scope = {"type": "http",
                 "asgi": {"version": "3.0", "spec_version": "2.4"},
                 "method": "GET", "headers": []}
        await asyncio.wait_for(response(scope, receive, send), timeout=10)
        return [send_times[i + 1] - send_times[i]
                for i in range(len(send_times) - 1)]

    send_gaps = asyncio.run(asgi_blocked_send())
    ck.check("ASGI send completed 4 bodies", len(send_gaps) == 3, f"gaps={send_gaps}")
    if len(send_gaps) == 3:
        # gaps[0] contains the injected 0.8s blocked send (~0.9); the two
        # gaps AFTER it must each remain a full ~0.1s, i.e. no catch-up burst.
        ck.check("post-block send gaps are both the full scaled gap",
                 0.06 <= send_gaps[1] <= 0.25 and 0.06 <= send_gaps[2] <= 0.25,
                 f"send_gaps={[round(g, 3) for g in send_gaps]} (first includes 0.8s block)")


# --------------------------------------------------------------------------- #
# Real uvicorn subprocess
# --------------------------------------------------------------------------- #
def start_server(port: int, log_path: Path) -> tuple[subprocess.Popen, object]:
    env = os.environ.copy()
    env["DATA_DIR"] = str(_DATA)
    env["PYTHONUNBUFFERED"] = "1"
    log_fh = open(log_path, "ab")  # noqa: SIM115
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT), env=env, stdout=log_fh, stderr=subprocess.STDOUT,
    )
    return proc, log_fh


def stop_server(proc: subprocess.Popen, fh: object) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)
    with __import__("contextlib").suppress(Exception):
        fh.close()  # type: ignore[attr-defined]


def wait_healthy(client: httpx.Client, proc: subprocess.Popen, timeout: float = 40) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early: {proc.returncode}")
        try:
            if client.get("/healthz", timeout=2).status_code == 200:
                return
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.25)
    raise RuntimeError("server not healthy")


def parse_lines(text: str) -> list[dict]:
    return [json.loads(x) for x in text.splitlines() if x.strip()]


def http_checks(ck: Checks, port: int) -> None:
    base = f"http://127.0.0.1:{port}"
    with httpx.Client(base_url=base, timeout=60) as client, \
            httpx.Client(base_url=base, timeout=30) as admin:
        ck.section("D. HTTP ordering, headers, validation and aliases")
        r = client.get(f"/logs/replay?from_id=1&to_id={N_ROWS}&speed=10")
        ck.check("replay returns 200 NDJSON", r.status_code == 200
                 and "application/x-ndjson" in r.headers.get("content-type", ""))
        ck.check("snapshot headers advertise full range",
                 r.headers.get("x-replay-total-rows") == str(N_ROWS)
                 and r.headers.get("x-replay-effective-to-id") == str(N_ROWS),
                 r.headers.get("x-replay-snapshot-max-id", ""))
        rows = parse_lines(r.text)
        ck.check("HTTP replay order is exactly (ts,id)",
                 [x["id"] for x in rows] == expected_order(),
                 f"n={len(rows)}")

        for url, code in [
            ("/logs/replay?from_id=1&to_id=2&speed=0", 422),
            ("/logs/replay?from_id=1&to_id=2&speed=10.1", 422),
            ("/logs/replay?from_id=abc", 422),
            ("/logs/replay?from_id=9&to_id=3", 400),
        ]:
            rr = client.get(url)
            ck.check(f"{url} -> {code}", rr.status_code == code, f"got {rr.status_code}")

        rr = client.get("/replay?start_id=2&end_id=5&rate=2")
        ids = [x["id"] for x in parse_lines(rr.text)]
        ck.check("alias path + start_id/end_id/rate works",
                 rr.status_code == 200 and ids == [2, 3, 5, 4], f"ids={ids}")

        rr = client.post("/api/replay", json={
            "from_id": 2, "to_id": 3, "speed": 10,
        })
        ck.check("POST JSON replay works", rr.status_code == 200
                 and [x["id"] for x in parse_lines(rr.text)] == [2, 3])

        ck.section("E. real-HTTP inter-arrival intervals track ts_delta/speed")
        # First 6 scripted rows have gaps 0.6,0,0.6,0.6,0 ... in ts order:
        # order ids = [2,3,5,6,1,4] offsets [0,0,1.2,1.2,.6,1.8]
        # sorted first six offsets: 0(id2),0(id3),.6(id1),1.2(id5),1.2(id6),1.8(id4)
        url = "/logs/replay?from_id=1&to_id=6&speed=6&batch_size=2"
        arrivals: list[float] = []
        ids: list[int] = []
        t0 = time.monotonic()
        with client.stream("GET", url) as resp:
            for line in resp.iter_lines():
                if line.strip():
                    arrivals.append(time.monotonic() - t0)
                    ids.append(json.loads(line)["id"])
        gaps = [arrivals[i + 1] - arrivals[i] for i in range(len(arrivals) - 1)]
        exp = expected_gaps()[:5]
        scaled = [g / 6.0 for g in exp]
        ok_order = ids == [2, 3, 1, 5, 6, 4]
        # Zero ts delta -> gap must be tiny; positive deltas -> ~scaled.
        interval_ok = True
        details = []
        for actual, target in zip(gaps, scaled):
            good = abs(actual - target) <= 0.18 if target > 0.02 else actual < 0.12
            interval_ok &= good
            details.append(f"got {actual:.3f}/exp {target:.3f}")
        ck.check("timed order as designed", ok_order, f"ids={ids}")
        ck.check("all inter-arrival gaps match ts_delta/speed within tolerance",
                 interval_ok, "; ".join(details))

        ck.section("F. no lease during waits; swap + appends keep range exact")
        # 16 rows, 0.5s gaps for the extra region is too quick; use the first
        # six controlled rows re-seeded? Instead replay the whole set at
        # speed=2 with batch_size=3 (~5.7s) to leave room to compact.
        with client.stream(
            "GET", f"/logs/replay?from_id=1&to_id={N_ROWS}&speed=2&batch_size=3"
        ) as resp:
            hdr_watermark = resp.headers.get("x-replay-snapshot-max-id")
            line_iter = resp.iter_lines()
            first = json.loads(next(line_iter))
            ck.check("replay stream started", first["id"] == expected_order()[0])

            # Let the first page lease close, then poll reader counts.
            time.sleep(0.4)
            gens = admin.get("/admin/generations").json()["generations"]
            ck.check("all generations show readers=0 while replay paces",
                     all(g["readers"] == 0 for g in gens),
                     str([(g["generation_id"][:14], g["readers"]) for g in gens]))

            # Append one row AFTER acceptance but BEFORE compaction.
            a1 = admin.post("/logs", json={"message": "post-accept-pre-swap"}).json()
            # Force a swap (test hook enabled for this server).
            cid = admin.post("/admin/compact", json={"force_swap": True}).json()["compaction_id"]
            end = time.monotonic() + 30
            job = None
            while time.monotonic() < end:
                job = admin.get(f"/admin/compactions/{cid}").json()
                if job["status"] != "running":
                    break
                time.sleep(0.1)
            ck.check("force compaction swapped during replay",
                     job and job["status"] == "swapped", str(job and job.get("status")))
            new_gid = job["new_generation_id"]
            old_gid = job["old_generation_id"]

            # Old gen must already be reclaimed: replay holds no lease, so the
            # swap reclaimed it immediately.
            old_desc = next(g for g in admin.get("/admin/generations").json()["generations"]
                            if g["generation_id"] == old_gid)
            ck.check("old generation reclaimed WHILE replay still running",
                     old_desc["status"] == "reclaimed" and old_desc["readers"] == 0,
                     f"status={old_desc['status']} readers={old_desc['readers']}")

            # Append another row AFTER the swap (lands in the new generation).
            a2 = admin.post("/logs", json={"message": "post-accept-post-swap"}).json()

            rest = [first]
            for line in line_iter:
                if line.strip():
                    rest.append(json.loads(line))

        replay_ids = [x["id"] for x in rest]
        ck.check("replay delivered the full acceptance range in order across swap",
                 replay_ids == expected_order(),
                 f"n={len(replay_ids)} expected={N_ROWS}")
        ck.check("rows appended after acceptance are NOT mixed into replay",
                 a1["id"] not in replay_ids and a2["id"] not in replay_ids
                 and all(i <= N_ROWS for i in replay_ids),
                 f"appended={a1['id']},{a2['id']}")
        ck.check("acceptance watermark header stayed at seeded max",
                 hdr_watermark == str(N_ROWS), hdr_watermark or "")
        ck.check("both post-acceptance appends are durable/readable",
                 client.get(f"/logs/{a1['id']}").status_code == 200
                 and client.get(f"/logs/{a2['id']}").status_code == 200)
        ck.check("new active generation is the compaction generation",
                 client.get("/healthz").json()["active_generation"] == new_gid)


def main() -> int:
    ck = Checks()
    db_path = _DATA / "gateway.db"
    build_controlled_db(db_path)
    print(f"replay self-test data dir: {_DATA}")

    inprocess_checks(ck)

    port = free_port()
    log_path = _TMP / "server.log"
    proc, fh = start_server(port, log_path)
    try:
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=60) as client:
            wait_healthy(client, proc)
            http_checks(ck, port)
    except Exception as exc:  # noqa: BLE001
        import traceback
        ck.check("HTTP replay scenario did not raise unexpectedly", False, repr(exc))
        traceback.print_exc()
        try:
            print((_TMP / "server.log").read_text(errors="replace")[-3000:])
        except Exception:  # noqa: BLE001
            pass
    finally:
        if proc.poll() is None:
            stop_server(proc, fh)

    print("\n" + "=" * 70)
    if ck.failures:
        print(f"RESULT: {ck.passed} passed, {len(ck.failures)} FAILED:")
        for f in ck.failures:
            print("  -", f)
        return 1
    print(f"RESULT: ALL {ck.passed} REPLAY CHECKS PASSED")
    print(f"(artifacts/logs kept at {_TMP})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
