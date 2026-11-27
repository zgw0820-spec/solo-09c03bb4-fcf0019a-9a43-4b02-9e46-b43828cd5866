"""SQLite generations, reader leases, the write pause gate and the manifest.

Core concurrency model
----------------------
* The active database is a :class:`Generation`.  Appends enter the
  :class:`WriteGate` and then read ``registry.current``; the compaction
  handoff flips ``registry.current`` while holding the gate paused, so every
  acknowledged append is unambiguously committed either to the old generation
  (and copied over in the delta) or directly to the new one.
* Every read that may span multiple statements/chunks takes a reader lease on
  one generation.  Leases pin a single WAL snapshot/connection.  When a
  generation is swapped out it becomes ``pending_reclamation``; only when its
  last lease is released is its connection closed / occupancy released and the
  generation marked ``reclaimed``.
* The manifest names exactly one enabled database.  Startup opens only that
  file.
"""
from __future__ import annotations

import contextlib
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional

from . import config

log = logging.getLogger("compactor.db")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS access_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT    NOT NULL,
    level       TEXT    NOT NULL DEFAULT 'INFO',
    gateway     TEXT    NOT NULL DEFAULT 'gateway-01',
    method      TEXT,
    path        TEXT,
    status      INTEGER,
    client_ip   TEXT,
    latency_ms  INTEGER,
    request_id  TEXT,
    message     TEXT    NOT NULL,
    extra_json  TEXT
);
CREATE INDEX IF NOT EXISTS idx_access_logs_ts      ON access_logs(ts);
CREATE INDEX IF NOT EXISTS idx_access_logs_level   ON access_logs(level);
CREATE INDEX IF NOT EXISTS idx_access_logs_status  ON access_logs(status);
CREATE INDEX IF NOT EXISTS idx_access_logs_gateway ON access_logs(gateway);
"""

INSERT_COLUMNS = [
    "ts", "level", "gateway", "method", "path", "status",
    "client_ip", "latency_ms", "request_id", "message", "extra_json",
]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def connect(path: Path | str) -> sqlite3.Connection:
    """Open a connection usable by the calling worker thread.

    ``check_same_thread=False`` because a streaming response may call
    ``next()`` on its generator from different AnyIO worker threads; access is
    serial per lease.  WAL is what lets old-snapshot readers and the writer
    coexist during/after compaction.
    """
    conn = sqlite3.connect(
        str(path),
        timeout=config.SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        check_same_thread=False,
        isolation_level=None,  # explicit BEGIN/COMMIT only
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout={config.SQLITE_BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def row_to_obj(row: sqlite3.Row | dict) -> dict:
    obj = dict(row)
    extra = obj.pop("extra_json", None)
    if extra:
        try:
            obj["extra"] = json.loads(extra)
        except (ValueError, TypeError):
            obj["extra_raw"] = extra
    return obj


# --------------------------------------------------------------------------- #
# Write gate: appends enter/leave; handoff gets a short exclusive pause.
# --------------------------------------------------------------------------- #
class WriteGate:
    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._paused = False
        self._active = 0

    def enter(self, timeout: float = 60.0) -> None:
        with self._cond:
            deadline = time.monotonic() + timeout
            while self._paused:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not self._cond.wait(timeout=remaining):
                    raise TimeoutError("write gate stayed paused for too long")
            self._active += 1

    def leave(self) -> None:
        with self._cond:
            self._active -= 1
            if self._active <= 0:
                self._active = 0
                self._cond.notify_all()

    @contextlib.contextmanager
    def pause(self, wait_timeout: float = 60.0) -> Iterator[None]:
        """Brief stop-the-world window for delta catch-up + switch."""
        with self._cond:
            self._paused = True
            try:
                deadline = time.monotonic() + wait_timeout
                while self._active > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(
                            f"{self._active} append(s) still in flight at handoff"
                        )
                    self._cond.wait(timeout=remaining)
                yield
            finally:
                self._paused = False
                self._cond.notify_all()

    @property
    def active_writers(self) -> int:
        with self._cond:
            return self._active

    @property
    def paused(self) -> bool:
        with self._cond:
            return self._paused


# --------------------------------------------------------------------------- #
# Manifest: the single source of truth for which DB survives a restart.
# --------------------------------------------------------------------------- #
def write_manifest(abs_db_path: Path, gen_id: str) -> dict:
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    rel = abs_db_path.relative_to(config.DATA_DIR).as_posix()
    payload = {
        "active_db": rel,
        "generation_id": gen_id,
        "enabled_at": now_iso(),
        "pid": os.getpid(),
        "version": 1,
    }
    with open(config.MANIFEST_TMP_PATH, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(config.MANIFEST_TMP_PATH, config.MANIFEST_PATH)
    # fsync the directory so the rename itself is durable.
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    dfd = os.open(config.DATA_DIR, flags)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    log.info("manifest switched: active_db=%s generation=%s", rel, gen_id)
    return payload


def read_manifest() -> Optional[dict]:
    if not config.MANIFEST_PATH.exists():
        return None
    with open(config.MANIFEST_PATH, "r", encoding="utf-8") as fh:
        return json.load(fh)


# --------------------------------------------------------------------------- #
# Generations + reader leases
# --------------------------------------------------------------------------- #
@dataclass
class Generation:
    gen_id: str
    rel_path: str
    abs_path: Path
    opened_at: str = field(default_factory=now_iso)
    status: str = "active"  # active | pending_reclamation | reclaimed
    readers: int = 0
    reclaimed_at: Optional[str] = None

    def describe(self) -> dict:
        size = None
        try:
            size = self.abs_path.stat().st_size
        except OSError:
            size = None
        return {
            "generation_id": self.gen_id,
            "db_path": self.rel_path,
            "status": self.status,
            "readers": self.readers,
            "file_bytes": size,
            "opened_at": self.opened_at,
            "reclaimed_at": self.reclaimed_at,
        }


class ReaderLease:
    """Pins one generation and one read snapshot for a whole query/stream."""

    def __init__(self, registry: "Registry", gen: Generation) -> None:
        self._registry = registry
        self.gen = gen
        self.conn: Optional[sqlite3.Connection] = None
        self._closed = False
        self._close_lock = threading.Lock()

    def connect(self) -> sqlite3.Connection:
        self.conn = connect(self.gen.abs_path)
        # One explicit read transaction => stable WAL snapshot for the full
        # lifetime of the stream, independent of later swaps.
        self.conn.execute("BEGIN")
        return self.conn

    def close(self) -> None:
        # Idempotent and thread-safe: the streaming generator's own finally and
        # the response-level cleanup can race after a client disconnect.
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
            conn = self.conn
            self.conn = None
        with contextlib.suppress(Exception):
            if conn is not None:
                conn.close()
        self._registry.release_reader(self.gen.gen_id)

    def __enter__(self) -> sqlite3.Connection:
        return self.connect()

    def __exit__(self, *exc: object) -> None:
        self.close()


class Registry:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.current: Optional[Generation] = None
        self.generations: dict[str, Generation] = {}

    # -- startup ----------------------------------------------------------- #
    def open_last_enabled(self) -> Generation:
        """Open exactly the database named by the manifest (or the default)."""
        manifest = read_manifest()
        if manifest and manifest.get("active_db"):
            rel = manifest["active_db"]
            gen_id = manifest.get("generation_id") or "gen-restored"
            source = "manifest"
        else:
            rel = config.DEFAULT_DB_REL
            gen_id = "gen-base-" + uuid.uuid4().hex[:8]
            source = "default"
            abs_path = config.DATA_DIR / rel
            if not abs_path.exists():
                raise FileNotFoundError(
                    f"no manifest and default database is missing: {abs_path}"
                )
            write_manifest(abs_path, gen_id)

        abs_path = (config.DATA_DIR / rel).resolve()
        if not abs_path.exists():
            raise FileNotFoundError(f"manifest names missing database: {abs_path}")

        # Validate/open the file once at startup.
        probe = connect(abs_path)
        try:
            probe.execute("SELECT 1").fetchone()
        finally:
            probe.close()

        gen = Generation(gen_id=gen_id, rel_path=rel, abs_path=abs_path)
        with self._lock:
            self.current = gen
            self.generations[gen.gen_id] = gen
        log.info(
            "STARTUP_OPEN source=%s active_db=%s generation=%s (only this database is opened)",
            source, rel, gen_id,
        )
        return gen

    # -- readers ----------------------------------------------------------- #
    def acquire_reader(self) -> ReaderLease:
        with self._lock:
            gen = self.current
            if gen is None:
                raise RuntimeError("registry has no active generation")
            if gen.status == "reclaimed":
                # Should never happen: current is always active.
                raise RuntimeError(f"active generation {gen.gen_id} already reclaimed")
            gen.readers += 1
        return ReaderLease(self, gen)

    def release_reader(self, gen_id: str) -> None:
        to_reclaim: Optional[Generation] = None
        with self._lock:
            gen = self.generations.get(gen_id)
            if gen is None:
                return
            gen.readers = max(0, gen.readers - 1)
            if gen.readers == 0 and gen.status == "pending_reclamation":
                self._reclaim_locked(gen)
                to_reclaim = gen
        if to_reclaim is not None:
            log.info("generation %s occupancy released after last reader", gen_id)

    def _reclaim_locked(self, gen: Generation) -> None:
        gen.status = "reclaimed"
        gen.reclaimed_at = now_iso()
        if config.RECLAIM_DELETE_FILES:
            for suffix in ("", "-wal", "-shm"):
                p = Path(str(gen.abs_path) + suffix)
                with contextlib.suppress(OSError):
                    p.unlink()
            log.info("generation %s files unlinked", gen.gen_id)

    # -- swap -------------------------------------------------------------- #
    def activate(
        self, new_abs_path: Path, new_gen_id: str
    ) -> tuple[Generation, Optional[Generation]]:
        """Atomically make ``new`` current; mark old pending/reclaim it."""
        new_rel = new_abs_path.relative_to(config.DATA_DIR).as_posix()
        new_gen = Generation(
            gen_id=new_gen_id, rel_path=new_rel, abs_path=new_abs_path, status="active"
        )
        reclaimed_now: Optional[Generation] = None
        with self._lock:
            old = self.current
            self.generations[new_gen.gen_id] = new_gen
            self.current = new_gen
            if old is not None and old.gen_id != new_gen.gen_id:
                old.status = "pending_reclamation"
                if old.readers == 0:
                    self._reclaim_locked(old)
                    reclaimed_now = old
        if old is not None:
            log.info(
                "SWAP old=%s -> new=%s; old status=%s readers=%d",
                old.gen_id,
                new_gen.gen_id,
                old.status,
                old.readers,
            )
        return new_gen, reclaimed_now

    def list_generations(self) -> list[dict]:
        with self._lock:
            return [g.describe() for g in self.generations.values()]

    def active(self) -> Generation:
        with self._lock:
            if self.current is None:
                raise RuntimeError("registry not initialised")
            return self.current
