"""Timestamp-paced historical log replay (NDJSON).

Why this module does NOT use :class:`~app.db.ReaderLease` for the whole replay
-----------------------------------------------------------------------------
The ordinary ``GET /logs/stream`` endpoint deliberately pins one generation
and one SQLite snapshot for its entire lifetime (including its demo sleeps).
A replay can run for minutes, so pinning a read transaction / generation
lease across the inter-record waits would block WAL recycling and delay
old-generation reclamation.  The replay therefore uses a different contract:

1. **Acceptance snapshot (id watermark).**  When the request is accepted we
   read the highest *committed* id once in a short lease.  This fixes a
   closed id set::

       effective_to = min(to_id, MAX(id) at acceptance)

   Rows appended later get higher ids and are excluded by ``id <=
   effective_to``, so logs committed after acceptance can never be mixed in.

2. **Bounded keyset pages.**  Rows are fetched in pages of at most
   ``batch_size`` via a deterministic ``(ts, id)`` keyset.  Every page is
   read inside its OWN short lease/read transaction which is closed before
   the page is paced or sent.  No lease or transaction is held while
   sleeping or while blocked on the client send.

3. **Swap-safe.**  After a compaction/swap the next page is read from the new
   active generation.  Compaction's watermark-delta catch-up guarantees the
   new generation contains every id up to the acceptance watermark, and the
   ``(ts, id)`` keyset cannot skip or duplicate rows across generations.

4. **Bounded memory.**  Exactly one bounded page (plus one NDJSON line) is
   resident at a time; memory is O(batch_size), independent of replay length.

Pacing / "no burst catch-up"
----------------------------
For adjacent records the wait is::

    (ts[i] - ts[i-1]) / speed

The clock starts when the previous chunk's send actually finished: the
timestamp is sampled when the async generator is resumed after ``yield``
(Starlette calls ``__anext__`` only after ``await send(previous_chunk)`` has
completed).  A stalled/slow send therefore shifts the whole chain later.  We
never compare against an absolute schedule, so there is no debt to "catch
up": after a stall every subsequent gap is again the full scaled timestamp
delta measured from that record's own send completion.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional

from .db import row_to_obj
from .runtime import runtime

log = logging.getLogger("compactor.replay")

MIN_SPEED = 1.0
MAX_SPEED = 10.0
DEFAULT_BATCH_SIZE = 200
MAX_BATCH_SIZE = 10_000

_REPLAY_COLUMNS = (
    "id, ts, level, gateway, method, path, status, "
    "client_ip, latency_ms, request_id, message, extra_json"
)

_PAGE_SQL_FIRST = f"""
SELECT {_REPLAY_COLUMNS}
FROM access_logs
WHERE id BETWEEN ? AND ?
ORDER BY ts ASC, id ASC
LIMIT ?
"""

_PAGE_SQL_NEXT = f"""
SELECT {_REPLAY_COLUMNS}
FROM access_logs
WHERE id BETWEEN ? AND ?
  AND (ts > ? OR (ts = ? AND id > ?))
ORDER BY ts ASC, id ASC
LIMIT ?
"""


@dataclass(frozen=True)
class ReplaySnapshot:
    """Immutable acceptance-time bounds for one replay request."""

    from_id: int
    requested_to_id: Optional[int]
    watermark_id: int
    effective_to: int
    total_rows: int
    generation_id: str

    def headers(self) -> dict[str, str]:
        h = {
            "Content-Type": "application/x-ndjson; charset=utf-8",
            "Cache-Control": "no-store",
            "X-Accel-Buffering": "no",
            "X-Replay-From-Id": str(self.from_id),
            "X-Replay-Snapshot-Max-Id": str(self.watermark_id),
            "X-Replay-Effective-To-Id": str(self.effective_to),
            "X-Replay-Total-Rows": str(self.total_rows),
            "X-Replay-Accepted-Generation": self.generation_id,
        }
        if self.requested_to_id is not None:
            h["X-Replay-Requested-To-Id"] = str(self.requested_to_id)
        return h


def parse_log_ts(value: Any) -> Optional[datetime]:
    """Parse the canonical ISO-8601 UTC timestamps used by this service.

    Also tolerates a trailing ``Z`` and naive timestamps (interpreted UTC).
    Returns ``None`` when the value cannot be parsed.
    """
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            text = str(value).strip()
            if text.endswith(("Z", "z")):
                text = text[:-1] + "+00:00"
            dt = datetime.fromisoformat(text)
        except (ValueError, TypeError):
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def resolve_snapshot(from_id: int, to_id: Optional[int]) -> ReplaySnapshot:
    """Read the acceptance-time committed watermark in one short lease.

    Must be called in a worker thread (sqlite I/O).  The lease/read
    transaction is closed before this function returns.
    """
    lease = runtime.registry.acquire_reader()
    try:
        conn = lease.connect()  # explicit BEGIN -> one consistent snapshot
        watermark_id = conn.execute(
            "SELECT COALESCE(MAX(id), 0) FROM access_logs"
        ).fetchone()[0]
        effective_to = watermark_id if to_id is None else min(int(to_id), int(watermark_id))
        if effective_to >= from_id:
            total_rows = conn.execute(
                "SELECT COUNT(*) FROM access_logs WHERE id BETWEEN ? AND ?",
                (from_id, effective_to),
            ).fetchone()[0]
        else:
            total_rows = 0
        generation_id = lease.gen.gen_id
    finally:
        lease.close()

    return ReplaySnapshot(
        from_id=from_id,
        requested_to_id=to_id,
        watermark_id=int(watermark_id),
        effective_to=int(effective_to),
        total_rows=int(total_rows),
        generation_id=generation_id,
    )


def fetch_replay_page(
    from_id: int,
    effective_to: int,
    batch_size: int,
    cursor: Optional[tuple[str, int]],
) -> tuple[list[dict[str, Any]], Optional[tuple[str, int]]]:
    """Fetch one bounded ``(ts, id)`` keyset page.

    Acquires and releases its own generation lease / read transaction, so no
    lease survives this call.  Always reads the CURRENT active generation:
    after a swap that is the compacted database which already contains every
    acknowledged row of the fixed replay range.
    """
    lease = runtime.registry.acquire_reader()
    try:
        conn = lease.connect()
        if cursor is None:
            rows = conn.execute(
                _PAGE_SQL_FIRST, (from_id, effective_to, batch_size)
            ).fetchall()
        else:
            cursor_ts, cursor_id = cursor
            rows = conn.execute(
                _PAGE_SQL_NEXT,
                (from_id, effective_to, cursor_ts, cursor_ts, cursor_id, batch_size),
            ).fetchall()
        page = [row_to_obj(r) for r in rows]
    finally:
        lease.close()

    if page:
        last = page[-1]
        next_cursor: Optional[tuple[str, int]] = (last["ts"], int(last["id"]))
    else:
        next_cursor = None
    return page, next_cursor


DisconnectCheck = Callable[[], Awaitable[bool]]


async def _paced_sleep(
    seconds: float,
    is_disconnected: Optional[DisconnectCheck],
) -> bool:
    """Sleep ``seconds`` while polling for client disconnect.

    Returns ``True`` if the full wait elapsed, ``False`` if the client went
    away.  Polling slices keep shutdown/disconnect responsive without
    changing the total wait.
    """
    if seconds <= 0:
        return True
    deadline = time.monotonic() + seconds
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return True
        if is_disconnected is not None:
            try:
                if await is_disconnected():
                    return False
            except Exception:  # noqa: BLE001 - disconnect probing is best effort
                pass
        # Recompute after the probe; cap each slice for prompt cancellation.
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return True
        try:
            await asyncio.sleep(min(0.25, remaining))
        except asyncio.CancelledError:
            raise


async def replay_ndjson(
    snapshot: ReplaySnapshot,
    speed: float,
    batch_size: int,
    is_disconnected: Optional[DisconnectCheck] = None,
    *,
    page_fetcher: Callable[..., Awaitable[Any]] | None = None,
) -> Any:
    """Async NDJSON generator implementing the pacing contract in the module
    docstring.

    ``page_fetcher`` is injectable for unit tests; by default the sqlite page
    fetch is dispatched to the AnyIO worker pool.
    """
    from starlette.concurrency import run_in_threadpool

    fetcher = page_fetcher or (
        lambda cursor: run_in_threadpool(
            fetch_replay_page,
            snapshot.from_id,
            snapshot.effective_to,
            batch_size,
            cursor,
        )
    )

    cursor: Optional[tuple[str, int]] = None
    prev_ts: Optional[datetime] = None
    # Sampled immediately after a chunk's yield resumes, i.e. right after the
    # previous ASGI send completed.  None before the first record.
    prev_sent_done_at: Optional[float] = None
    emitted = 0
    started = time.monotonic()

    log.info(
        "replay accepted: ids %d..%d (watermark=%d, rows=%d) speed=%gx batch=%d gen=%s",
        snapshot.from_id,
        snapshot.effective_to,
        snapshot.watermark_id,
        snapshot.total_rows,
        speed,
        batch_size,
        snapshot.generation_id,
    )

    try:
        while True:
            page, cursor = await fetcher(cursor)
            if not page:
                break

            for obj in page:
                current_ts = parse_log_ts(obj.get("ts"))

                if prev_ts is not None and current_ts is not None:
                    scaled_gap = max(0.0, (current_ts - prev_ts).total_seconds()) / speed
                    if prev_sent_done_at is not None:
                        # Time already spent since the previous send finished
                        # (normally ~0; includes a cross-page fetch).  Never
                        # subtract a stall that happened BEFORE the anchor:
                        # a blocked send delays the anchor itself, so no debt
                        # is ever accumulated.
                        remaining = scaled_gap - (time.monotonic() - prev_sent_done_at)
                        if remaining > 0:
                            alive = await _paced_sleep(remaining, is_disconnected)
                            if not alive:
                                log.info(
                                    "replay aborted by client disconnect after %d rows",
                                    emitted,
                                )
                                return

                line = json.dumps(obj, ensure_ascii=False, default=str) + "\n"
                yield line.encode("utf-8")
                emitted += 1

                # The generator resumes here only after Starlette has awaited
                # send() for the chunk above.  Anchor the next gap to the
                # ACTUAL send completion, not to any absolute schedule.
                prev_sent_done_at = time.monotonic()
                prev_ts = current_ts if current_ts is not None else prev_ts

        log.info(
            "replay finished: emitted=%d rows in %.3fs (ids %d..%d, speed=%gx)",
            emitted,
            time.monotonic() - started,
            snapshot.from_id,
            snapshot.effective_to,
            speed,
        )
    except asyncio.CancelledError:
        log.info(
            "replay cancelled after %d row(s) (client gone or shutdown)", emitted
        )
        raise
    # No lease/connection is referenced here: every page closed its own.
