#!/usr/bin/env python3
"""End-to-end self-test for the online compaction service.

It boots a REAL single-process uvicorn server (subprocess) on a fresh tiny
bloated sample DB and verifies:

  1. sample DB really has free pages;
  2. append + id-range NDJSON stream + get-by-id;
  3. compaction while appends are in flight -> swapped, smaller receipt,
     watermark delta catch-up, every acknowledged write still readable;
  4. a stream started before a swap stays pinned to the old generation,
     old gen is pending_reclamation with an open file descriptor, and is
     reclaimed (fd released) once the last old query finishes;
  5. injected pre-swap failure: failed receipt, candidate removed, original
     generation keeps serving and new writes succeed;
  6. shrink-gate rejection path: no swap, original keeps serving;
  7. restart opens ONLY the generation named by the manifest and all
     acknowledged writes survive.

Run:  .venv/bin/python scripts/selftest.py
Exit code 0 only if every check passes.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.seed import create_sample_db  # noqa: E402


# --------------------------------------------------------------------------- #
# Tiny assertion collector
# --------------------------------------------------------------------------- #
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


def wait_healthy(client: httpx.Client, proc: subprocess.Popen, timeout: float = 40.0) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early with code {proc.returncode}")
        try:
            r = client.get("/healthz", timeout=2)
            if r.status_code == 200:
                return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.25)
    raise RuntimeError(f"server did not become healthy: {last}")


def start_server(data_dir: Path, port: int, log_path: Path) -> tuple[subprocess.Popen, object]:
    env = os.environ.copy()
    env["DATA_DIR"] = str(data_dir)
    env["ENABLE_FAULT_INJECTION"] = "1"
    env["RECLAIM_DELETE_FILES"] = "true"
    env["PYTHONUNBUFFERED"] = "1"
    log_fh = open(log_path, "ab")  # noqa: SIM115
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT),
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
    )
    return proc, log_fh


def stop_server(proc: subprocess.Popen, log_fh: object) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)
    with __import__("contextlib").suppress(Exception):
        log_fh.close()  # type: ignore[attr-defined]


def wait_job(client: httpx.Client, cid: str, timeout: float = 40.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        j = client.get(f"/admin/compactions/{cid}").json()
        if j["status"] != "running":
            return j
        time.sleep(0.1)
    raise AssertionError(f"compaction {cid} did not finish")


def wait_phase(client: httpx.Client, cid: str, phase: str, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = client.get(f"/admin/compactions/{cid}").json()
        if last.get("phase") == phase:
            return last
        if last.get("status") != "running":
            return last
        time.sleep(0.03)
    raise AssertionError(f"compaction {cid} never reached phase {phase}: {last}")


def wait_gen_status(client: httpx.Client, gid: str, status: str, timeout: float = 8.0) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        gens = client.get("/admin/generations").json()["generations"]
        for g in gens:
            if g["generation_id"] == gid:
                last = g
                if g["status"] == status:
                    return g
        time.sleep(0.08)
    raise AssertionError(f"generation {gid} never became {status}: {last}")


def gen_desc(client: httpx.Client, gid: str) -> dict:
    for g in client.get("/admin/generations").json()["generations"]:
        if g["generation_id"] == gid:
            return g
    raise AssertionError(f"generation {gid} missing")


def fd_targets(pid: int) -> set[str]:
    out: set[str] = set()
    fd_dir = f"/proc/{pid}/fd"
    for name in os.listdir(fd_dir):
        try:
            out.add(os.readlink(f"{fd_dir}/{name}"))
        except OSError:
            pass
    return out


def data_fds(pid: int, data_dir: Path) -> set[str]:
    base = str(data_dir)
    return {t for t in fd_targets(pid) if t.startswith(base)}


def parse_ndjson(text: str) -> list[dict]:
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def append(client: httpx.Client, message: str, **extra) -> dict:
    body = {"message": message, **extra}
    r = client.post("/logs", json=body)
    assert r.status_code == 201, r.text
    return r.json()


def main() -> int:
    ck = Checks()
    tmp = Path(tempfile.mkdtemp(prefix="gc-selftest-")).resolve()
    data_dir = tmp / "data"
    data_dir.mkdir()
    port = free_port()
    base_url = f"http://127.0.0.1:{port}"
    print(f"self-test data dir: {data_dir}")

    # ------------------------------------------------------------------ #
    ck.section("1. build bloated sample DB")
    seed_report = create_sample_db(data_dir / "gateway.db", rows=30_000, keep=5_000)
    print(json.dumps(seed_report, indent=2))
    ck.check("sample has many freelist pages", seed_report["freelist_count"] > 300,
             f"freelist={seed_report['freelist_count']}")
    ck.check("sample file is bloated (>3MB)", seed_report["file_bytes"] > 3_000_000,
             f"bytes={seed_report['file_bytes']}")
    ck.check("most space is free",
             seed_report["free_bytes_estimate"] > seed_report["file_bytes"] * 0.55)

    log1 = tmp / "server1.log"
    proc, fh = start_server(data_dir, port, log1)
    timeout = httpx.Timeout(60.0)
    try:
        with httpx.Client(base_url=base_url, timeout=timeout) as client:
            wait_healthy(client, proc)

            # ---------------------------------------------------------- #
            ck.section("2. basic append / get / stream")
            h = client.get("/healthz").json()
            g1 = h["active_generation"]
            ck.check("healthz ok", h["status"] == "ok" and bool(g1), g1)

            stats0 = client.get("/admin/stats").json()
            ck.check("stats sees 5000 seeded rows", stats0["row_count"] == 5000,
                     f"rows={stats0['row_count']}")
            ck.check("live DB reports free pages", stats0["freelist_pages"] > 300,
                     f"freelist={stats0['freelist_pages']}")

            basic_ids = []
            for i in range(3):
                a = append(client, f"basic-{i}", gateway="gw-selftest")
                basic_ids.append(a["id"])
            got = client.get(f"/logs/{basic_ids[1]}").json()
            ck.check("get appended log by id", got["message"] == "basic-1")

            txt = client.get(
                f"/logs/stream?from_id={basic_ids[0]}&to_id={basic_ids[-1]}"
            ).text
            rows = parse_ndjson(txt)
            ck.check("stream returns exact id range",
                     [r["id"] for r in rows] == basic_ids,
                     f"{len(rows)} rows")

            # ---------------------------------------------------------- #
            ck.section("3. compaction with appends during live copy window")
            r = client.post("/admin/compact", json={"live_delay_ms": 2600})
            ck.check("compact accepted with 202", r.status_code == 202, r.text[:200])
            cid = r.json()["compaction_id"]
            wait_phase(client, cid, "live_delay")

            during_ids = []
            for i in range(14):
                during_ids.append(append(client, f"during-compact-{i}")["id"])
                time.sleep(0.09)

            job = wait_job(client, cid)
            print("receipt #1:", json.dumps({
                k: job.get(k) for k in (
                    "status", "swapped", "size_before_start_bytes", "size_before_bytes",
                    "compacted_copy_bytes", "size_after_bytes", "delta_rows",
                    "copy_seconds", "handoff_pause_seconds", "old_generation_id",
                    "new_generation_id")
            }, indent=2))
            g2 = job.get("new_generation_id")
            ck.check("job status swapped", job["status"] == "swapped", job.get("error") or "")
            ck.check("receipt says swapped=true", job["swapped"] is True)
            ck.check("new file strictly smaller",
                     isinstance(job["size_after_bytes"], int)
                     and job["size_after_bytes"] < job["size_before_bytes"],
                     f"{job['size_before_bytes']} -> {job['size_after_bytes']}")
            ck.check("full copy happened outside pause (copy_seconds recorded)",
                     isinstance(job["copy_seconds"], (int, float)) and job["copy_seconds"] >= 0)
            ck.check("handoff pause was brief (<2s)",
                     isinstance(job["handoff_pause_seconds"], (int, float))
                     and job["handoff_pause_seconds"] < 2.0,
                     f"{job['handoff_pause_seconds']}s")
            ck.check("all live-window appends caught as delta",
                     job["delta_rows"] == len(during_ids),
                     f"delta={job['delta_rows']} expected={len(during_ids)}")
            ck.check("manifest names candidate",
                     job["manifest"] and job["manifest"]["generation_id"] == g2)

            # Every acknowledged write is queryable after swap.
            missing = [i for i in during_ids
                       if client.get(f"/logs/{i}").status_code != 200]
            ck.check("every acknowledged during-compaction id is readable", not missing,
                     f"missing={missing}")
            txt = client.get(
                f"/logs/stream?from_id={during_ids[0]}&to_id={during_ids[-1]}"
            ).text
            srows = parse_ndjson(txt)
            ck.check("post-swap stream has contiguous appended ids",
                     [r["id"] for r in srows] == during_ids
                     and [r["message"] for r in srows] == [f"during-compact-{i}" for i in range(14)])
            stats1 = client.get("/admin/stats").json()
            ck.check("row count includes seed + all appends",
                     stats1["row_count"] == 5000 + 3 + 14,
                     f"rows={stats1['row_count']}")
            ck.check("stats active generation is G2",
                     stats1["active_generation"] == g2)

            manifest = json.loads((data_dir / "manifest.json").read_text())
            ck.check("manifest file persisted with G2",
                     manifest["generation_id"] == g2
                     and manifest["active_db"] == job["candidate_db_path"])

            # ---------------------------------------------------------- #
            ck.section("4. slow query pinned to old snapshot + reclamation")
            lo, hi = during_ids[0], during_ids[-1]
            pinned_gen = None
            with client.stream(
                "GET",
                f"/logs/stream?from_id={lo}&to_id={hi}&chunk_size=1&chunk_delay_ms=400",
            ) as resp:
                ck.check("stream http 200", resp.status_code == 200)
                pinned_gen = resp.headers.get("x-db-generation")
                ck.check("stream header pins G2", pinned_gen == g2,
                         f"header={pinned_gen}")
                it = resp.iter_lines()
                first_line = next(it)
                first_obj = json.loads(first_line)
                ck.check("first streamed row is range start", first_obj["id"] == lo)

                # While the old stream sleeps between chunks: compact again.
                r2 = client.post("/admin/compact", json={
                    "live_delay_ms": 700, "force_swap": True,
                })
                cid2 = r2.json()["compaction_id"]
                wait_phase(client, cid2, "live_delay")
                marker = append(client, "marker-after-second-swap")
                job2 = wait_job(client, cid2)
                ck.check("second compaction swapped", job2["status"] == "swapped",
                         job2.get("error") or "")
                g3 = job2["new_generation_id"]

                g2desc = wait_gen_status(client, g2, "pending_reclamation", timeout=5)
                ck.check("old G2 pending_reclamation while query runs",
                         g2desc["status"] == "pending_reclamation" and g2desc["readers"] >= 1,
                         f"readers={g2desc['readers']}")

                rel_g2 = gen_desc(client, g2)["db_path"]
                abs_g2 = str((data_dir / rel_g2).resolve())
                g2_base = os.path.basename(rel_g2)
                links = data_fds(proc.pid, data_dir)
                ck.check("old G2 file still held open (occupancy)",
                         any(g2_base in t for t in links),
                         f"fds={sorted(t.replace(str(data_dir), '<d>') for t in links)}")

                # Drain the REST of the old snapshot.
                lines = [first_line]
                for line in it:
                    if line.strip():
                        lines.append(line)
                old_rows = parse_ndjson("\n".join(lines))
                ck.check("old query reads full original range to the end",
                         [r["id"] for r in old_rows] == during_ids,
                         f"got {len(old_rows)} rows")
            # response context closed -> generator finally released lease

            g2after = wait_gen_status(client, g2, "reclaimed", timeout=6)
            ck.check("G2 reclaimed after last old query ended",
                     g2after["status"] == "reclaimed")
            ck.check("G2 old db files unlinked by reclamation",
                     not (data_dir / rel_g2).exists()
                     and not Path(str(data_dir / rel_g2) + "-wal").exists())
            time.sleep(0.2)
            links2 = data_fds(proc.pid, data_dir)
            ck.check("G2 file descriptor released after reclamation",
                     not any(g2_base in t for t in links2),
                     f"fds={sorted(t.replace(str(data_dir), '<d>') for t in links2)}")

            # ---------------------------------------------------------- #
            ck.section("4b. client disconnect releases the reader lease")
            with client.stream(
                "GET", "/logs/stream?from_id=1&chunk_size=1&chunk_delay_ms=400"
            ) as dresp:
                dg = dresp.headers.get("x-db-generation")
                dit = dresp.iter_lines()
                next(dit)
                dresp.close()  # abandon the stream before it finishes
            readers_after_disconnect = None
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                readers_after_disconnect = gen_desc(client, dg)["readers"]
                if readers_after_disconnect == 0:
                    break
                time.sleep(0.1)
            ck.check("reader count drops to 0 after client disconnect",
                     readers_after_disconnect == 0,
                     f"generation={dg} readers={readers_after_disconnect}")

            # ---------------------------------------------------------- #
            ck.section("5. failure before swap keeps old DB serving")
            active_before_fail = client.get("/healthz").json()["active_generation"]
            ck.check("active is G3 before fault", active_before_fail == g3)
            r3 = client.post("/admin/compact",
                             json={"fault": "before_switch", "live_delay_ms": 500})
            cid3 = r3.json()["compaction_id"]
            wait_phase(client, cid3, "live_delay")
            fail_window_ids = [append(client, "during-failed-compact")["id"]
                               for _ in range(2)]
            job3 = wait_job(client, cid3)
            ck.check("faulted job marked failed", job3["status"] == "failed"
                     and job3["swapped"] is False, job3.get("error", ""))
            ck.check("failure is the injected one",
                     "injected failure" in (job3.get("error") or ""))
            ck.check("active generation unchanged after failure",
                     client.get("/healthz").json()["active_generation"] == g3)
            cand_rel = job3.get("candidate_db_path")
            ck.check("failed candidate file removed",
                     cand_rel and not (data_dir / cand_rel).exists())
            post_fail = append(client, "after-failure-append")
            for i in fail_window_ids + [post_fail["id"]]:
                ck.check(f"log {i} readable on original DB",
                         client.get(f"/logs/{i}").status_code == 200)

            # ---------------------------------------------------------- #
            ck.section("6. shrink-gate rejection does not swap")
            r4 = client.post("/admin/compact",
                             json={"min_savings_bytes": 10 ** 12})
            cid4 = r4.json()["compaction_id"]
            job4 = wait_job(client, cid4)
            ck.check("oversized threshold -> skipped",
                     job4["status"] == "skipped" and job4["swapped"] is False,
                     job4.get("reason") or "")
            ck.check("receipt still carries before/after bytes",
                     isinstance(job4["size_before_bytes"], int)
                     and isinstance(job4["size_after_bytes"], int),
                     f"{job4['size_before_bytes']} / {job4['size_after_bytes']}")
            ck.check("G3 still active after skip",
                     client.get("/healthz").json()["active_generation"] == g3)
            skip_append = append(client, "after-skip-append")
            ck.check("append/read works after skip",
                     client.get(f"/logs/{skip_append['id']}").status_code == 200)

            all_marker_ids = during_ids + [marker["id"], post_fail["id"],
                                          skip_append["id"]]

        # -------------------------------------------------------------- #
        ck.section("7. restart opens only the last enabled database")
        restart_marker = None
        with httpx.Client(base_url=base_url, timeout=timeout) as client:
            restart_marker = append(client, "pre-restart-marker")
            expected_gen = client.get("/healthz").json()["active_generation"]
            expected_rel = next(
                g["db_path"] for g in client.get("/admin/generations").json()["generations"]
                if g["generation_id"] == expected_gen
            )

        stop_server(proc, fh)
        proc2, fh2 = start_server(data_dir, port, log1.with_name("server2.log"))
        try:
            with httpx.Client(base_url=base_url, timeout=timeout) as client2:
                wait_healthy(client2, proc2)
                h2 = client2.get("/healthz").json()
                ck.check("active generation id restored from manifest",
                         h2["active_generation"] == expected_gen,
                         f"{h2['active_generation']} != {expected_gen}")
                ck.check("active db rel path restored", h2["active_db"] == expected_rel)

                missing = [i for i in all_marker_ids + [restart_marker["id"]]
                           if client2.get(f"/logs/{i}").status_code != 200]
                ck.check("all acknowledged writes survive restart", not missing,
                         f"missing={missing}")
                st = client2.get("/admin/stats").json()
                txt = client2.get("/logs/stream?from_id=1").text
                ck.check("full stream row count matches stats",
                         len(parse_ndjson(txt)) == st["row_count"],
                         f"stream={len(parse_ndjson(txt))} stats={st['row_count']}")

                # While a post-restart query runs, only manifest DB has an fd.
                min_id = st["min_id"]
                with client2.stream(
                    "GET",
                    f"/logs/stream?from_id={min_id}&to_id={min_id}"
                    "&chunk_size=1&chunk_delay_ms=1000",
                ) as resp:
                    it = resp.iter_lines()
                    next(it)
                    time.sleep(0.4)
                    links = data_fds(proc2.pid, data_dir)
                    db_mains = {t for t in links if t.endswith(".db")}
                    active_abs = str((data_dir / expected_rel).resolve())
                    ck.check("active manifest DB is open during query",
                             any(t == active_abs or t.endswith(expected_rel) for t in db_mains),
                             str(sorted(db_mains)))
                    other_gens = [
                        t for t in db_mains
                        if "/generations/" in t and not t.endswith(expected_rel)
                    ]
                    ck.check("no other generation DB is opened after restart",
                             not other_gens, f"others={other_gens}")
                    for _ in it:
                        pass

            log2_text = (tmp / "server2.log").read_text(errors="replace")
            ck.check("startup log records manifest-only open",
                     "STARTUP_OPEN source=manifest" in log2_text
                     and expected_gen in log2_text)
        finally:
            stop_server(proc2, fh2)

    except Exception as exc:  # noqa: BLE001 - record, still print summary
        import traceback
        ck.check("self-test scenario did not raise unexpectedly", False, repr(exc))
        traceback.print_exc()
    finally:
        if proc.poll() is None:
            stop_server(proc, fh)

    # ------------------------------------------------------------------ #
    print("\n" + "=" * 70)
    if ck.failures:
        print(f"RESULT: {ck.passed} passed, {len(ck.failures)} FAILED:")
        for f in ck.failures:
            print("  -", f)
        return 1
    print(f"RESULT: ALL {ck.passed} CHECKS PASSED")
    print(f"(artifacts/logs kept at {tmp})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
