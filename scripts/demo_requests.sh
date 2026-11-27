#!/usr/bin/env bash
# =============================================================================
# Online compaction demo: append logs WHILE compaction is running.
#
# Usage:
#   BASE=http://127.0.0.1:8000 bash scripts/demo_requests.sh
#
# Requirements on the host: curl, jq.
# The service must already be running (docker compose up --build).
# =============================================================================
set -u

BASE="${BASE:-http://127.0.0.1:8000}"
DELAY_MS="${DELAY_MS:-5000}"     # keep the copy phase open this long (demo hook)
N_APPEND="${N_APPEND:-12}"

c_reset='\033[0m'; c_cyan='\033[36m'; c_green='\033[32m'; c_yellow='\033[33m'
say() { printf "\n${c_cyan}▶ %s${c_reset}\n" "$*"; }
ok()  { printf "${c_green}✔ %s${c_reset}\n" "$*"; }
dim() { printf "${c_yellow}  %s${c_reset}\n" "$*"; }

need() { command -v "$1" >/dev/null 2>&1 || { echo "missing required tool: $1" >&2; exit 2; }; }
need curl; need jq

say "0. health + before stats ($BASE)"
curl -fsS "$BASE/healthz" | jq .
BEFORE=$(curl -fsS "$BASE/admin/stats")
echo "$BEFORE" | jq '{active_generation, active_db, row_count, max_id, freelist_pages, main_file_bytes, free_bytes_estimate}'
BEFORE_BYTES=$(echo "$BEFORE" | jq -r .main_file_bytes)

say "1. ordinary append before compaction"
curl -fsS -X POST "$BASE/logs" -H 'Content-Type: application/json' \
  -d '{"message":"before compaction","gateway":"gw-demo","level":"INFO"}' | jq '{id, generation, message}'

say "2. start compaction (full online copy first; demo window ${DELAY_MS}ms)"
RESP=$(curl -fsS -X POST "$BASE/admin/compact" -H 'Content-Type: application/json' \
  -d "{\"live_delay_ms\":$DELAY_MS}")
CID=$(echo "$RESP" | jq -r .compaction_id)
echo "$RESP" | jq .
dim "compaction id = $CID"

# Wait until the full copy is done and the job is in its live window.
for _ in $(seq 1 50); do
  PHASE=$(curl -fsS "$BASE/admin/compactions/$CID" | jq -r .phase)
  [ "$PHASE" = "live_delay" ] && break
  sleep 0.1
done
dim "compaction phase is now: $PHASE (writes are fully open)"

say "3. append $N_APPEND logs WHILE compaction is in progress"
IDS=()
for i in $(seq 1 "$N_APPEND"); do
  R=$(curl -fsS -X POST "$BASE/logs" -H 'Content-Type: application/json' \
    -d "{\"message\":\"append-during-compaction #$i\",\"gateway\":\"gw-demo\",\"extra\":{\"i\":$i}}")
  ID=$(echo "$R" | jq -r .id)
  GEN=$(echo "$R" | jq -r .generation)
  IDS+=("$ID")
  printf "  appended id=%s generation=%s http=201 at %s\n" "$ID" "$GEN" "$(date +%H:%M:%S.%3N)"
  sleep 0.25
done

say "4. wait for the compaction receipt"
while :; do
  JOB=$(curl -fsS "$BASE/admin/compactions/$CID")
  ST=$(echo "$JOB" | jq -r .status)
  [ "$ST" != "running" ] && break
  sleep 0.2
done
echo "$JOB" | jq '{
  id, status, swapped, reason, error,
  old_generation_id, new_generation_id,
  size_before_bytes, compacted_copy_bytes, size_after_bytes,
  delta_rows, snapshot_watermark_id, final_rows,
  copy_seconds, handoff_pause_seconds, total_seconds
}'
AFTER_BYTES=$(echo "$JOB" | jq -r .size_after_bytes)
if [ "$(echo "$JOB" | jq -r .swapped)" = "true" ]; then
  ok "swapped: main DB $BEFORE_BYTES -> $AFTER_BYTES bytes"
else
  dim "not swapped (reason=$(echo "$JOB" | jq -r .reason)); before=$BEFORE_BYTES candidate=$AFTER_BYTES"
fi

say "5. every acknowledged append is queryable after swap (id range stream)"
LO="${IDS[0]}"; HI="${IDS[-1]}"
dim "streaming NDJSON ids $LO..$HI"
STREAMED=$(curl -fsS "$BASE/logs/stream?from_id=$LO&to_id=$HI")
echo "$STREAMED" | jq -c '{id, message}'
N=$(echo "$STREAMED" | jq -s 'length')
[ "$N" = "$N_APPEND" ] && ok "all $N_APPEND acknowledged writes streamed back" \
                      || echo "expected $N_APPEND rows, got $N"

say "6. generations (old one is reclaimed when it has no long-running reader)"
curl -fsS "$BASE/admin/generations" | jq '.generations[] | {generation_id, status, readers, db_path, file_bytes}'

say "7. after stats"
curl -fsS "$BASE/admin/stats" | jq '{active_generation, active_db, row_count, max_id, freelist_pages, main_file_bytes}'

cat <<TIP

${c_green}Demo complete.${c_reset}

Also try a slow query pinned across a swap (two terminals):

  # terminal A - stream slowly, note the x-db-generation header
  curl -i -N "$BASE/logs/stream?from_id=1&chunk_size=1&chunk_delay_ms=2000"

  # terminal B - force another swap (needs ENABLE_FAULT_INJECTION=true)
  curl -X POST "$BASE/admin/compact" -H 'Content-Type: application/json' \\
       -d '{"force_swap":true}'
  curl -s "$BASE/admin/generations" | jq    # old gen: pending_reclamation -> reclaimed
TIP
