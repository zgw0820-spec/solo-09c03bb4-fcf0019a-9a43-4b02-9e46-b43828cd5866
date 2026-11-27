"""Create a sample gateway SQLite database with plenty of free pages.

It inserts ``--rows`` access logs and then deletes the older majority WITHOUT
running VACUUM.  SQLite therefore keeps the file at roughly its bloated size
while ``PRAGMA freelist_count`` shows thousands of free pages -- exactly the
"logs deleted but the database file did not shrink" situation.

Usage:
    python -m app.seed [--db PATH] [--rows N] [--keep N] [--force]
"""
from __future__ import annotations

import argparse
import os
import random
import sqlite3
import time
from pathlib import Path

from .db import SCHEMA_SQL, connect

_METHODS = ["GET", "POST", "PUT", "DELETE", "PATCH"]
_PATHS = [
    "/v1/logs", "/v1/events", "/v1/gateways", "/v1/routes",
    "/healthz", "/metrics", "/v1/telemetry", "/v1/alerts",
]
_IPS = ["10.0.0.1", "10.0.1.24", "172.16.4.8", "192.168.10.77", "8.8.8.8"]
_LEVELS = ["INFO", "INFO", "INFO", "WARN", "ERROR", "DEBUG"]


def _remove_sidecars(db_path: Path) -> None:
    for suffix in ("", "-wal", "-shm", "-journal"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            p.unlink()


def create_sample_db(
    db_path: Path | str,
    rows: int = 200_000,
    keep: int = 20_000,
    batch_size: int = 5_000,
    force: bool = True,
    seed: int = 42,
) -> dict:
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if force and db_path.exists():
        _remove_sidecars(db_path)
    elif db_path.exists():
        raise FileExistsError(f"{db_path} already exists (use --force)")

    rng = random.Random(seed)
    t0 = time.monotonic()

    # Build in rollback journal mode first for fast bulk load; the service
    # switches the finished file to WAL on open.
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.execute("PRAGMA synchronous=OFF")
    conn.execute("PRAGMA cache_size=-200000")  # ~200MB page cache
    conn.executescript(SCHEMA_SQL)

    start_ts = time.time() - 86_400 * 30
    inserted = 0
    while inserted < rows:
        n = min(batch_size, rows - inserted)
        batch = []
        for i in range(n):
            idx = inserted + i
            ts = time.strftime(
                "%Y-%m-%dT%H:%M:%S", time.gmtime(start_ts + idx * 7)
            ) + f".{rng.randrange(0, 999999):06d}+00:00"
            status = rng.choice([200, 200, 200, 201, 204, 301, 400, 404, 429, 500, 502])
            level = "ERROR" if status >= 500 else ("WARN" if status >= 400 else rng.choice(_LEVELS))
            batch.append((
                ts,
                level,
                f"gw-{rng.randrange(1, 9):02d}",
                rng.choice(_METHODS),
                rng.choice(_PATHS),
                status,
                rng.choice(_IPS),
                rng.randrange(1, 1_500),
                f"req-{rng.getrandbits(48):012x}",
                # Padding makes each row realistic-ish and the bloat visible.
                f"gateway access log seq={idx} " + ("payload-" + rng.getrandbits(32).to_bytes(4, "big").hex() + " ") * 3,
                None,
            ))
        conn.executemany(
            """INSERT INTO access_logs
               (ts, level, gateway, method, path, status, client_ip,
                latency_ms, request_id, message, extra_json)
               VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            batch,
        )
        conn.commit()
        inserted += n

    max_id = conn.execute("SELECT MAX(id) FROM access_logs").fetchone()[0]
    delete_below = max_id - keep
    cur = conn.execute("DELETE FROM access_logs WHERE id <= ?", (delete_below,))
    deleted = cur.rowcount
    conn.commit()

    # Bring file to a clean consistent state; deliberately DO NOT VACUUM so the
    # freed pages stay on the freelist and the file stays large.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    page_count = conn.execute("PRAGMA page_count").fetchone()[0]
    freelist = conn.execute("PRAGMA freelist_count").fetchone()[0]
    page_size = conn.execute("PRAGMA page_size").fetchone()[0]
    remaining = conn.execute("SELECT COUNT(*) FROM access_logs").fetchone()[0]
    conn.commit()
    conn.close()

    size_bytes = db_path.stat().st_size
    report = {
        "db_path": str(db_path),
        "rows_inserted": rows,
        "rows_deleted": deleted,
        "rows_remaining": remaining,
        "max_id": max_id,
        "page_size": page_size,
        "page_count": page_count,
        "freelist_count": freelist,
        "free_bytes_estimate": freelist * page_size,
        "file_bytes": size_bytes,
        "elapsed_seconds": round(time.monotonic() - t0, 3),
    }
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=None)
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--rows", type=int, default=int(os.getenv("SAMPLE_ROWS", "200000")))
    parser.add_argument("--keep", type=int, default=int(os.getenv("SAMPLE_KEEP", "20000")))
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument("--no-force", action="store_true")
    args = parser.parse_args()

    if args.db:
        db_path = args.db
    else:
        data_dir = args.data_dir or Path(os.getenv("DATA_DIR", Path(__file__).resolve().parent.parent / "data"))
        db_path = data_dir / os.getenv("DB_FILENAME", "gateway.db")

    report = create_sample_db(
        db_path,
        rows=args.rows,
        keep=args.keep,
        batch_size=args.batch_size,
        force=not args.no_force,
    )
    for k, v in report.items():
        print(f"{k}: {v}")


if __name__ == "__main__":
    main()
