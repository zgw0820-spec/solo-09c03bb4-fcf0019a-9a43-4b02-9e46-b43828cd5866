"""FastAPI application: append-only log ingest, ID-range streaming and
single-process online compaction control plane.

Run:
    uvicorn app.main:app --host 0.0.0.0 --port 8000
"""
from __future__ import annotations

import json
import logging
import shutil
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import Body, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse

from . import config
from .db import row_to_obj
from .jobs import CompactionBusy
from .runtime import runtime
from .schemas import CompactRequest, LogIn
from .seed import create_sample_db

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("compactor.api")


class LeaseStreamingResponse(StreamingResponse):
    """StreamingResponse that guarantees its reader lease is released even if
    the client disconnects and the sync generator's own ``finally`` is delayed.
    ``lease.close()`` is idempotent, so the normal fully-consumed path is a
    harmless second call.
    """

    def __init__(self, *args, lease=None, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._lease = lease

    async def __call__(self, scope, receive, send) -> None:  # type: ignore[override]
        try:
            await super().__call__(scope, receive, send)
        finally:
            if self._lease is not None:
                self._lease.close()


def ensure_first_run_database() -> None:
    """Make sure a first boot has a bloated sample database."""
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    config.GEN_DIR.mkdir(parents=True, exist_ok=True)

    if config.MANIFEST_PATH.exists():
        return
    default_db = config.DATA_DIR / config.DEFAULT_DB_REL
    if default_db.exists():
        return  # registry will stamp the manifest for the existing file

    if config.BUNDLED_SAMPLE_DB.exists():
        log.info("first run: copying bundled sample database %s", config.BUNDLED_SAMPLE_DB)
        shutil.copyfile(config.BUNDLED_SAMPLE_DB, default_db)
    else:
        log.info("first run: generating sample database with free pages")
        create_sample_db(
            default_db, rows=config.SEED_ROWS, keep=config.SEED_KEEP
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    ensure_first_run_database()
    runtime.startup()
    yield


app = FastAPI(
    title="Gateway Log Compactor",
    version="1.0.0",
    description=(
        "Single-process online SQLite compaction API. Logs are appended only "
        "through POST /logs and streamable by id range via GET /logs/stream."
    ),
    lifespan=lifespan,
)


# --------------------------------------------------------------------------- #
# Meta
# --------------------------------------------------------------------------- #
@app.get("/", tags=["meta"])
def root() -> dict:
    gen = runtime.registry.current
    return {
        "service": "gateway-log-compactor",
        "active_generation": gen.gen_id if gen else None,
        "active_db": gen.rel_path if gen else None,
        "endpoints": {
            "append_log": "POST /logs",
            "get_log": "GET /logs/{id}",
            "stream_logs": "GET /logs/stream?from_id=1&to_id=100&chunk_size=500",
            "compact": "POST /admin/compact",
            "compaction_receipt": "GET /admin/compactions/{id}",
            "generations": "GET /admin/generations",
            "stats": "GET /admin/stats",
            "healthz": "GET /healthz",
        },
    }


@app.get("/healthz", tags=["meta"])
def healthz() -> dict:
    gen = runtime.registry.current
    return {
        "status": "ok",
        "active_generation": gen.gen_id if gen else None,
        "active_db": gen.rel_path if gen else None,
        "write_paused": runtime.gate.paused,
        "running_compaction": runtime.jobs._running_id,  # noqa: SLF001
    }


# --------------------------------------------------------------------------- #
# Logs: the only runtime write path
# --------------------------------------------------------------------------- #
@app.post("/logs", status_code=201, tags=["logs"])
def append_log(item: LogIn) -> dict:
    import uuid
    from datetime import datetime, timezone

    values = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="microseconds"),
        "level": item.level.upper(),
        "gateway": item.gateway or "gateway-01",
        "method": item.method,
        "path": item.path,
        "status": item.status,
        "client_ip": item.client_ip,
        "latency_ms": item.latency_ms,
        "request_id": item.request_id or f"req-{uuid.uuid4().hex[:16]}",
        "message": item.message,
        "extra_json": json.dumps(item.extra, ensure_ascii=False) if item.extra else None,
    }

    # Entering the gate before reading registry.current makes the append vs
    # handoff ordering exhaustive (see module docstring of app.db).
    runtime.gate.enter()
    try:
        gen = runtime.registry.active()
        from .db import connect  # local: tiny hot path, keeps import list obvious

        conn = connect(gen.abs_path)
        try:
            cols = list(values.keys())
            placeholders = ",".join("?" for _ in cols)
            cur = conn.execute(
                f"INSERT INTO access_logs ({','.join(cols)}) VALUES ({placeholders})",
                [values[c] for c in cols],
            )
            new_id = cur.lastrowid
        finally:
            conn.close()
    finally:
        runtime.gate.leave()

    return {
        "id": new_id,
        "generation": gen.gen_id,
        "db": gen.rel_path,
        "acknowledged": True,
        **values,
    }


@app.get("/logs/stream", tags=["logs"])
def stream_logs(
    from_id: int = Query(default=1, ge=1),
    to_id: Optional[int] = Query(default=None),
    chunk_size: int = Query(default=500, ge=1, le=10_000),
    chunk_delay_ms: int = Query(default=0, ge=0, le=config.MAX_DELAY_MS),
):
    """Stream an id range as NDJSON.

    The response pins the generation active when the query starts and a single
    read snapshot, so a concurrent compaction/swap cannot change what this
    query reads.  ``chunk_delay_ms`` is a demo/test hook used to keep a stream
    open across a swap.
    """
    lease = runtime.registry.acquire_reader()
    try:
        conn = lease.connect()  # issues BEGIN
        # First read pins the WAL snapshot; also resolves the open upper bound.
        max_id = conn.execute("SELECT COALESCE(MAX(id),0) FROM access_logs").fetchone()[0]
        effective_to = to_id if to_id is not None else max_id
        if effective_to < from_id:
            raise HTTPException(
                status_code=400,
                detail=f"to_id ({effective_to}) must be >= from_id ({from_id})",
            )
        cursor = conn.execute(
            """SELECT id, ts, level, gateway, method, path, status,
                      client_ip, latency_ms, request_id, message, extra_json
               FROM access_logs
               WHERE id BETWEEN ? AND ?
               ORDER BY id""",
            (from_id, effective_to),
        )
    except HTTPException:
        lease.close()
        raise
    except Exception:
        lease.close()
        raise

    gen = lease.gen
    headers = {
        "Content-Type": "application/x-ndjson; charset=utf-8",
        "X-Db-Generation": gen.gen_id,
        "X-Db-Path": gen.rel_path,
        "X-Snapshot-From-Id": str(from_id),
        "X-Snapshot-To-Id": str(effective_to),
        "Cache-Control": "no-store",
    }

    def ndjson_generator():
        emitted = 0
        try:
            while True:
                rows = cursor.fetchmany(chunk_size)
                if not rows:
                    break
                lines = [
                    json.dumps(row_to_obj(r), ensure_ascii=False, default=str)
                    for r in rows
                ]
                emitted += len(lines)
                yield ("\n".join(lines) + "\n").encode("utf-8")
                # Demo hook: stay inside the lease between chunks.
                if chunk_delay_ms > 0 and len(rows) == chunk_size:
                    time.sleep(chunk_delay_ms / 1000.0)
            log.info(
                "stream gen=%s ids %d..%d emitted=%d finished on pinned generation",
                gen.gen_id, from_id, effective_to, emitted,
            )
        finally:
            lease.close()

    return LeaseStreamingResponse(ndjson_generator(), headers=headers, lease=lease)


@app.get("/logs/{log_id}", tags=["logs"])
def get_log(log_id: int) -> dict:
    lease = runtime.registry.acquire_reader()
    try:
        conn = lease.connect()
        row = conn.execute(
            "SELECT * FROM access_logs WHERE id = ?", (log_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"log id {log_id} not found")
        result = row_to_obj(row)
        result["_generation"] = lease.gen.gen_id
        return result
    finally:
        lease.close()


# --------------------------------------------------------------------------- #
# Admin: compaction + generations + stats
# --------------------------------------------------------------------------- #
def _start_compaction_job(req: CompactRequest, wait: bool) -> JSONResponse | dict:
    try:
        job = runtime.jobs.start(req.model_dump())
    except CompactionBusy as exc:
        raise HTTPException(
            status_code=409,
            detail={"message": "another compaction is running", "compaction_id": str(exc)},
        ) from exc

    if wait:
        # One-call style: block until the receipt is final and return it with 200.
        final = runtime.jobs.wait_for(job["id"], timeout=120.0)
        return final or job

    # Default: asynchronous job, poll the receipt_url.
    return JSONResponse(
        status_code=202,
        content={
            "compaction_id": job["id"],
            "status": job["status"],
            "phase": job["phase"],
            "receipt_url": f"/admin/compactions/{job['id']}",
        },
    )


@app.post("/admin/compact", tags=["admin"])
def start_compaction(
    wait: bool = Query(default=False, description="block and return the final receipt"),
    req: CompactRequest = Body(default_factory=CompactRequest),
):
    return _start_compaction_job(req, wait)


@app.post("/compact", tags=["admin"])
def compact_alias(
    req: CompactRequest = Body(default_factory=CompactRequest),
):
    """Convenience alias: synchronous, returns the final receipt directly."""
    return _start_compaction_job(req, wait=True)


@app.get("/admin/compactions", tags=["admin"])
def list_compactions() -> dict:
    return {"compactions": runtime.jobs.list_jobs()}


@app.get("/admin/compactions/{compaction_id}", tags=["admin"])
def get_compaction(compaction_id: str) -> dict:
    job = runtime.jobs.get(compaction_id)
    if job is None:
        raise HTTPException(status_code=404, detail="unknown compaction id")
    return job


@app.get("/admin/generations", tags=["admin"])
def list_generations() -> dict:
    return {
        "active_generation": runtime.registry.current.gen_id if runtime.registry.current else None,
        "generations": runtime.registry.list_generations(),
    }


@app.get("/admin/stats", tags=["admin"])
def stats() -> dict:
    gen = runtime.registry.active()
    lease = runtime.registry.acquire_reader()
    try:
        conn = lease.connect()
        row_count, max_id, min_id = conn.execute(
            "SELECT COUNT(*), COALESCE(MAX(id),0), COALESCE(MIN(id),0) FROM access_logs"
        ).fetchone()
        page_count = conn.execute("PRAGMA page_count").fetchone()[0]
        freelist = conn.execute("PRAGMA freelist_count").fetchone()[0]
        page_size = conn.execute("PRAGMA page_size").fetchone()[0]
        journal_mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    finally:
        lease.close()

    main_size = _safe_stat(gen.abs_path)
    wal_size = _safe_stat(Path(str(gen.abs_path) + "-wal"))
    return {
        "active_generation": gen.gen_id,
        "active_db": gen.rel_path,
        "journal_mode": journal_mode,
        "row_count": row_count,
        "min_id": min_id,
        "max_id": max_id,
        "page_count": page_count,
        "page_size": page_size,
        "freelist_pages": freelist,
        "free_bytes_estimate": freelist * page_size,
        "main_file_bytes": main_size,
        "wal_file_bytes": wal_size,
        "write_paused": runtime.gate.paused,
        "active_writers": runtime.gate.active_writers,
        "reclaim_delete_files": config.RECLAIM_DELETE_FILES,
    }


def _safe_stat(path: Path) -> Optional[int]:
    try:
        return path.stat().st_size
    except OSError:
        return None
