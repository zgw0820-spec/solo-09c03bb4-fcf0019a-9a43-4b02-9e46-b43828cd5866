"""Online compaction job orchestration.

Phases
------
1. ``copy``      - full compacted copy with ``VACUUM INTO`` while writes and
                   reads continue normally.  THIS is the whole-database copy;
                   it never sits inside the brief write pause.
2. ``live_delay``- optional demo/test hook; still fully writable.
3. ``handoff``   - brief :class:`~app.db.WriteGate` pause.  In-flight appends
                   finish, rows above the snapshot watermark are copied into
                   the candidate, sizes are measured and the shrink gate is
                   evaluated.
4. ``switch``    - atomically persist the manifest and flip the registry.

Any failure before the registry switch leaves the old generation untouched
and serving; the candidate file is discarded and writes continue.
"""
from __future__ import annotations

import contextlib
import json
import logging
import threading
import time
import traceback
import uuid
from pathlib import Path
from typing import Any, Optional

from . import config
from .db import Generation, Registry, WriteGate, connect, now_iso, write_manifest

log = logging.getLogger("compactor.jobs")


class CompactionBusy(RuntimeError):
    pass


class CompactionManager:
    def __init__(self, gate: WriteGate, registry: Registry) -> None:
        self.gate = gate
        self.registry = registry
        self._lock = threading.RLock()
        self._jobs: dict[str, dict[str, Any]] = {}
        self._order: list[str] = []
        self._running_id: Optional[str] = None
        self._done_events: dict[str, threading.Event] = {}

    # ------------------------------------------------------------------ #
    def start(self, options: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            if self._running_id is not None:
                running = self._jobs.get(self._running_id)
                if running and running["status"] == "running":
                    raise CompactionBusy(self._running_id)
                self._running_id = None

            job_id = "cmp-" + time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
            job: dict[str, Any] = {
                "id": job_id,
                "status": "running",       # running|swapped|skipped|failed
                "phase": "queued",         # queued|copy|live_delay|handoff|switch|done
                "swapped": False,
                "reason": None,
                "error": None,
                "started_at": now_iso(),
                "finished_at": None,
                "size_before_start_bytes": None,
                "size_before_bytes": None,
                "size_before_wal_bytes": None,
                "compacted_copy_bytes": None,
                "size_after_bytes": None,
                "size_after_wal_bytes": None,
                "snapshot_watermark_id": None,
                "snapshot_rows": None,
                "delta_rows": None,
                "final_rows": None,
                "final_max_id": None,
                "copy_seconds": None,
                "handoff_pause_seconds": None,
                "total_seconds": None,
                "old_generation_id": None,
                "new_generation_id": None,
                "candidate_db_path": None,
                "manifest": None,
                "options": options,
                "events": [],
            }
            self._jobs[job_id] = job
            self._order.append(job_id)
            self._running_id = job_id
            self._done_events[job_id] = threading.Event()

        thread = threading.Thread(
            target=self._safe_run, args=(job_id, options), name=f"compact-{job_id}", daemon=True
        )
        thread.start()
        return self.get(job_id)  # type: ignore[return-value]

    def get(self, job_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            job = self._jobs.get(job_id)
            return json.loads(json.dumps(job, default=str)) if job else None

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self.get(jid) for jid in reversed(self._order)]  # type: ignore[misc]

    def wait_for(self, job_id: str, timeout: float = 120.0) -> Optional[dict[str, Any]]:
        """Block until the job's worker signals completion (or timeout)."""
        with self._lock:
            event = self._done_events.get(job_id)
        if event is not None:
            event.wait(timeout)
        return self.get(job_id)

    def _update(self, job_id: str, **fields: Any) -> None:
        with self._lock:
            self._jobs[job_id].update(fields)

    def _event(self, job_id: str, message: str) -> None:
        line = f"{now_iso()} {message}"
        with self._lock:
            self._jobs[job_id]["events"].append(line)
        log.info("[%s] %s", job_id, message)

    def _finish_running_slot(self) -> None:
        with self._lock:
            self._running_id = None

    # ------------------------------------------------------------------ #
    def _safe_run(self, job_id: str, options: dict[str, Any]) -> None:
        started = time.monotonic()
        try:
            self._run(job_id, options, started)
        except Exception as exc:  # noqa: BLE001 - report every failure in receipt
            tb = traceback.format_exc(limit=6)
            with self._lock:
                current_status = self._jobs[job_id].get("status")
            # Never rewrite a terminal success/skip outcome if a stray error
            # occurs after the manifest/switch already completed.
            if current_status in {"swapped", "skipped"}:
                log.exception(
                    "[%s] error after terminal state %s", job_id, current_status
                )
                self._append_receipt(self.get(job_id))
                self._finish_running_slot()
                return
            log.exception("[%s] compaction failed before swap", job_id)
            # Pre-swap failure: discard the candidate; old gen stays active.
            candidate_rel = self._jobs[job_id].get("candidate_db_path")
            if candidate_rel:
                cand = config.DATA_DIR / candidate_rel
                for suffix in ("", "-wal", "-shm"):
                    with contextlib.suppress(OSError):
                        Path(str(cand) + suffix).unlink()
            with self._lock:
                job = self._jobs[job_id]
                job["status"] = "failed"
                job["phase"] = "failed_before_swap"
                job["swapped"] = False
                job["error"] = f"{type(exc).__name__}: {exc}"
                job["traceback_tail"] = tb
                job["finished_at"] = now_iso()
                job["total_seconds"] = round(time.monotonic() - started, 4)
            self._event(job_id, f"FAILED before swap: {exc}; original database remains active")
            self._append_receipt(self.get(job_id))
        finally:
            self._finish_running_slot()
            event = self._done_events.get(job_id)
            if event is not None:
                event.set()

    # ------------------------------------------------------------------ #
    def _run(self, job_id: str, options: dict[str, Any], started: float) -> None:
        def opt_int(key: str, default: int = 0) -> int:
            try:
                return int(options.get(key, default) or 0)
            except (TypeError, ValueError):
                return default

        live_delay_ms = min(max(opt_int("live_delay_ms"), 0), config.MAX_DELAY_MS)
        min_savings_bytes = max(opt_int("min_savings_bytes"), 0)
        fault = options.get("fault")
        if fault and not config.ENABLE_FAULT_INJECTION:
            fault = None  # silently ignore unless explicitly enabled
        force_swap = bool(options.get("force_swap")) and config.ENABLE_FAULT_INJECTION

        old: Generation = self.registry.active()
        old_path: Path = old.abs_path
        self._update(
            job_id,
            old_generation_id=old.gen_id,
            size_before_start_bytes=self._stat(old_path),
            size_before_wal_bytes=self._stat(Path(str(old_path) + "-wal")),
            phase="copy",
        )
        self._event(job_id, f"phase=copy start full online copy via VACUUM INTO from {old.rel_path}")

        config.GEN_DIR.mkdir(parents=True, exist_ok=True)
        candidate_path = config.GEN_DIR / f"{job_id}.db"
        for suffix in ("", "-wal", "-shm"):
            p = Path(str(candidate_path) + suffix)
            if p.exists():
                p.unlink()
        rel_candidate = candidate_path.relative_to(config.DATA_DIR).as_posix()
        self._update(job_id, candidate_db_path=rel_candidate)

        # ---- Phase 1: FULL database copy/compaction, writes allowed ----- #
        t_copy = time.monotonic()
        src = connect(old_path)
        try:
            escaped = str(candidate_path).replace("'", "''")
            # Path is server-generated; doubling quotes makes the literal safe.
            src.execute(f"VACUUM INTO '{escaped}'")
        finally:
            src.close()
        copy_seconds = round(time.monotonic() - t_copy, 4)

        compacted_bytes = self._stat(candidate_path)
        probe = connect(candidate_path)
        try:
            integrity = probe.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                raise RuntimeError(f"candidate integrity_check failed: {integrity}")
            watermark = probe.execute("SELECT COALESCE(MAX(id),0) FROM access_logs").fetchone()[0]
            snapshot_rows = probe.execute("SELECT COUNT(*) FROM access_logs").fetchone()[0]
        finally:
            probe.close()

        self._update(
            job_id,
            copy_seconds=copy_seconds,
            compacted_copy_bytes=compacted_bytes,
            snapshot_watermark_id=watermark,
            snapshot_rows=snapshot_rows,
        )
        self._event(
            job_id,
            f"phase=copy done in {copy_seconds}s; compacted_copy_bytes={compacted_bytes}, "
            f"watermark_id={watermark}, rows={snapshot_rows}",
        )

        if fault == "copy_failure":
            raise RuntimeError("injected copy failure")

        # ---- Optional demo window: still fully writable ------------------ #
        if live_delay_ms > 0:
            self._update(job_id, phase="live_delay")
            self._event(
                job_id,
                f"phase=live_delay sleeping {live_delay_ms} ms; appends remain fully open",
            )
            time.sleep(live_delay_ms / 1000.0)

        if fault == "after_copy_before_pause":
            raise RuntimeError("injected failure after full copy, before handoff")

        # ---- Phase 2: brief pause + delta catch-up + gate + switch ------ #
        self._update(job_id, phase="handoff")
        t_handoff = time.monotonic()
        switched = False
        skip_reason: Optional[str] = None
        size_before = size_after = 0
        delta_rows = 0
        final_rows = final_max = 0
        new_gen_id = "gen-" + uuid.uuid4().hex[:10]
        manifest_payload: Optional[dict] = None
        old_after_switch: Optional[Generation] = None

        with self.gate.pause():
            self._event(job_id, "phase=handoff write pause acquired; in-flight appends drained")

            handoff_conn = connect(old_path)
            try:
                # Best-effort fold of old WAL into the main file so the "before"
                # byte count reflects committed appends.  May not truncate if an
                # old-snapshot reader is active; copying frames still works.
                with _silent_sqlite():
                    handoff_conn.execute("PRAGMA wal_checkpoint(PASSIVE)")

                size_before = self._stat(old_path)
                self._update(
                    job_id,
                    size_before_bytes=size_before,
                    size_before_wal_bytes=self._stat(Path(str(old_path) + "-wal")),
                )

                # Delta: append-only table, so every missing row has id > watermark.
                handoff_conn.execute("ATTACH DATABASE ? AS cand", (str(candidate_path),))
                handoff_conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = handoff_conn.execute(
                        "INSERT INTO cand.access_logs "
                        "SELECT * FROM main.access_logs WHERE id > ?",
                        (watermark,),
                    )
                    delta_rows = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0
                    # Keep AUTOINCREMENT sequence at/above the source of truth.
                    handoff_conn.execute(
                        "INSERT OR REPLACE INTO cand.sqlite_sequence(name, seq) "
                        "SELECT name, seq FROM main.sqlite_sequence "
                        "WHERE name='access_logs'"
                    )
                    handoff_conn.execute("COMMIT")
                except Exception:
                    handoff_conn.execute("ROLLBACK")
                    raise
                with _silent_sqlite():
                    handoff_conn.execute("DETACH DATABASE cand")
            finally:
                handoff_conn.close()

            # Finalise candidate: WAL -> main file, verify, measure.
            cand_conn = connect(candidate_path)
            try:
                cand_conn.execute("PRAGMA journal_mode=WAL")
                with _silent_sqlite():
                    cand_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                integrity = cand_conn.execute("PRAGMA integrity_check").fetchone()[0]
                if integrity != "ok":
                    raise RuntimeError(f"final candidate integrity_check failed: {integrity}")
                final_rows, final_max = cand_conn.execute(
                    "SELECT COUNT(*), COALESCE(MAX(id),0) FROM access_logs"
                ).fetchone()
            finally:
                cand_conn.close()

            size_after = self._stat(candidate_path)
            self._update(
                job_id,
                delta_rows=delta_rows,
                final_rows=final_rows,
                final_max_id=final_max,
                size_after_bytes=size_after,
                size_after_wal_bytes=self._stat(Path(str(candidate_path) + "-wal")),
            )
            self._event(
                job_id,
                f"delta catch-up rows={delta_rows}, final_rows={final_rows}, "
                f"size_before={size_before}, size_after={size_after}",
            )

            if fault == "before_switch":
                raise RuntimeError("injected failure immediately before manifest/switch")

            # ---- The shrink gate: swap only if the file truly got smaller.
            savings = size_before - size_after
            if force_swap:
                skip_reason = None
                self._event(
                    job_id,
                    "force_swap test hook active: bypassing shrink gate "
                    f"(natural comparison: {size_after} < {size_before} is "
                    f"{size_after < size_before})",
                )
            elif size_after >= size_before:
                skip_reason = "candidate_not_smaller"
            elif savings < min_savings_bytes:
                skip_reason = "savings_below_min_savings_bytes"

            if skip_reason is not None:
                self._event(
                    job_id,
                    f"shrink gate rejected swap ({skip_reason}): "
                    f"{size_after} >=/not-enough-vs {size_before}; staying on {old.gen_id}",
                )
            else:
                # Persist the manifest FIRST (crash -> restart opens candidate),
                # then flip the in-process pointer while writes are still paused.
                manifest_payload = write_manifest(candidate_path, new_gen_id)
                _new_gen, old_after_switch = self.registry.activate(candidate_path, new_gen_id)
                switched = True
                self._event(
                    job_id,
                    f"SWITCHED active generation={new_gen_id}; "
                    f"old={old.gen_id} status={old.status} readers={old.readers}",
                )
        # Write gate released here: waiting appends proceed on the new gen.

        handoff_seconds = round(time.monotonic() - t_handoff, 4)

        if not switched:
            # Pre-swap outcome (gate rejected): discard candidate, old serves on.
            for suffix in ("", "-wal", "-shm"):
                with contextlib.suppress(OSError):
                    Path(str(candidate_path) + suffix).unlink()
            self._update(
                job_id,
                status="skipped",
                phase="done",
                swapped=False,
                reason=skip_reason,
                handoff_pause_seconds=handoff_seconds,
                finished_at=now_iso(),
                total_seconds=round(time.monotonic() - started, 4),
            )
            self._event(job_id, "done: no swap; original database remains active and writable")
        else:
            self._update(
                job_id,
                status="swapped",
                phase="done",
                swapped=True,
                reason=None,
                handoff_pause_seconds=handoff_seconds,
                new_generation_id=new_gen_id,
                manifest=manifest_payload,
                finished_at=now_iso(),
                total_seconds=round(time.monotonic() - started, 4),
            )
            if old_after_switch is not None and old_after_switch.status == "reclaimed":
                self._event(job_id, "old generation had no readers: occupancy released immediately")
        self._append_receipt(self.get(job_id))  # type: ignore[arg-type]

    # ------------------------------------------------------------------ #
    @staticmethod
    def _stat(path: Path) -> Optional[int]:
        try:
            return path.stat().st_size
        except OSError:
            return None

    @staticmethod
    def _append_receipt(job: Optional[dict[str, Any]]) -> None:
        if not job:
            return
        try:
            config.DATA_DIR.mkdir(parents=True, exist_ok=True)
            line = config.DATA_DIR / "compaction_receipts.jsonl"
            with open(line, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(job, ensure_ascii=False, default=str) + "\n")
        except OSError:
            log.warning("could not persist compaction receipt", exc_info=True)


class _silent_sqlite:
    """Some PRAGMAs (e.g. checkpoint/truncate with readers) may warn; ignore."""

    def __enter__(self) -> "_silent_sqlite":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> bool:
        import sqlite3

        return exc_type is not None and issubclass(exc_type, sqlite3.DatabaseError)  # type: ignore[arg-type]
