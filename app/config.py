"""Runtime configuration (environment variables).

All paths default to the project directory so the service can run locally
without Docker; docker-compose overrides DATA_DIR to /app/data.
"""
from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


DATA_DIR = Path(os.getenv("DATA_DIR", str(PROJECT_ROOT / "data"))).expanduser().resolve()
GEN_DIR = DATA_DIR / "generations"
MANIFEST_PATH = DATA_DIR / "manifest.json"
MANIFEST_TMP_PATH = DATA_DIR / "manifest.json.tmp"
MANIFEST_NAME = "manifest.json"

#: Filename used only for a first-run database when no manifest exists.
DEFAULT_DB_REL = os.getenv("DB_FILENAME", "gateway.db")

#: A pre-built bloated sample database shipped with the repository/image.
BUNDLED_SAMPLE_DB = PROJECT_ROOT / "sample" / "gateway.sample.db"

#: When the last reader of a swapped-out generation goes away, close its
#: connections AND unlink the old db/wal/shm files.  The new active generation
#: already contains every acknowledged row, so this completes reclamation.
#: Set RECLAIM_DELETE_FILES=false to keep old files for audit/forensics;
#: handles/locks are released either way.
RECLAIM_DELETE_FILES = _env_bool("RECLAIM_DELETE_FILES", True)

#: Fault injection hooks are test-only and disabled unless explicitly enabled.
ENABLE_FAULT_INJECTION = _env_bool("ENABLE_FAULT_INJECTION", False)

#: Demo/test delay parameters are accepted but capped.
MAX_DELAY_MS = _env_int("MAX_DELAY_MS", 30_000)

#: Seed sizing for first-run auto seeding (the bundled sample is preferred).
SEED_ROWS = _env_int("SAMPLE_ROWS", 200_000)
SEED_KEEP = _env_int("SAMPLE_KEEP", 20_000)

SQLITE_BUSY_TIMEOUT_MS = 30_000
