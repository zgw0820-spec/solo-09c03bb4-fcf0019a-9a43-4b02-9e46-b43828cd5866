#!/bin/sh
# First-boot preparation for the gateway compactor container.
# If the mounted data volume has no manifest/database yet, materialise the
# bundled bloated sample database there.  When a manifest exists (including
# one that points at a compacted generation), do nothing: uvicorn opens only
# the last enabled database named by that manifest.
set -eu

DATA_DIR="${DATA_DIR:-/app/data}"
DB_FILENAME="${DB_FILENAME:-gateway.db}"
mkdir -p "$DATA_DIR/generations"

if [ ! -f "$DATA_DIR/manifest.json" ] && [ ! -f "$DATA_DIR/$DB_FILENAME" ]; then
  if [ -f /app/sample/gateway.sample.db ]; then
    echo "[entrypoint] first boot: copying bundled sample DB (with free pages)"
    cp /app/sample/gateway.sample.db "$DATA_DIR/$DB_FILENAME"
  else
    echo "[entrypoint] first boot: generating sample DB via app.seed"
    python -m app.seed --data-dir "$DATA_DIR"
  fi
else
  echo "[entrypoint] existing data dir detected; manifest controls which DB is opened"
fi

echo "[entrypoint] exec: $*"
exec "$@"
