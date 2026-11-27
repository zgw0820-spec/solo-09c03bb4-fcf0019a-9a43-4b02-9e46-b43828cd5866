#!/usr/bin/env bash
# =============================================================================
# Replay demo: see the send intervals with wall-clock arrival timestamps.
#
# Usage:
#   BASE=http://127.0.0.1:8000 bash scripts/demo_replay.sh
#   FROM_ID=108001 TO_ID=108006 SPEED=10 bash scripts/demo_replay.sh
#
# Requirements on the host: curl.  jq is optional (nicer JSON).
# The service must already be running (docker compose up --build).
# =============================================================================
set -u

BASE="${BASE:-http://127.0.0.1:8000}"
SPEED="${SPEED:-10}"

c_cyan='\033[36m'; c_green='\033[32m'; c_yellow='\033[33m'; c_reset='\033[0m'
say() { printf "\n${c_cyan}▶ %s${c_reset}\n" "$*"; }
dim() { printf "${c_yellow}  %s${c_reset}\n" "$*"; }

need() { command -v "$1" >/dev/null 2>&1 || { echo "missing required tool: $1" >&2; exit 2; }; }
need curl

# Pick the first five retained rows of whatever DB is active unless told.
if [ -z "${FROM_ID:-}" ]; then
  need jq
  STATS=$(curl -fsS "$BASE/admin/stats")
  FROM_ID=$(echo "$STATS" | jq -r .min_id)
  MAX_ID=$(echo "$STATS" | jq -r .max_id)
  TO_ID="${TO_ID:-$((FROM_ID + 4))}"
  [ "$TO_ID" -gt "$MAX_ID" ] && TO_ID="$MAX_ID"
else
  TO_ID="${TO_ID:-$((FROM_ID + 4))}"
fi

say "health"
curl -fsS "$BASE/healthz"; echo

say "replay ids $FROM_ID..$TO_ID at ${SPEED}x"
dim "Each NDJSON line is prefixed with its LOCAL arrival time."
dim "Bundled sample rows are ~7s of log time apart -> ~0.7s at 10x."
dim "The gap is ts_delta/${SPEED}, counted from the previous send completion."
echo

# `curl -N` disables buffering; the while-loop stamps each line as it arrives.
curl -sN -D /tmp/replay-headers.$$ \
  "$BASE/logs/replay?from_id=$FROM_ID&to_id=$TO_ID&speed=$SPEED" \
| while IFS= read -r line; do
    [ -z "$line" ] && continue
    now=$(date +%H:%M:%S.%3N)
    if command -v jq >/dev/null 2>&1; then
      id=$(printf '%s' "$line" | jq -r .id)
      ts=$(printf '%s' "$line" | jq -r .ts)
      msg=$(printf '%s' "$line" | jq -r .message)
      printf "${c_green}%s${c_reset}  id=%-7s ts=%s  %s\n" "$now" "$id" "${ts:11:12}" "$msg"
    else
      printf '%s  %s\n' "$now" "$line"
    fi
  done
rm -f /tmp/replay-headers.$$

cat <<TIP

${c_cyan}Things to try:${c_reset}

  # faster / slower playback (speed must be 1..10):
  SPEED=1  bash scripts/demo_replay.sh
  SPEED=10 bash scripts/demo_replay.sh

  # POST JSON with parameter aliases:
  curl -N -X POST $BASE/logs/replay -H 'Content-Type: application/json' \\
       -d '{"start_id":'$FROM_ID',"end_id":'$TO_ID',"speed":10}'

  # While a slow replay runs, readers stay 0 and compaction can swap freely:
  curl -sN '$BASE/logs/replay?from_id=$FROM_ID&to_id=$((TO_ID+20))&speed=1' &
  watch -n .5 'curl -s $BASE/admin/generations | jq ".generations[]|{id:.generation_id,status,readers}"'
  curl -X POST $BASE/admin/compact -H 'Content-Type: application/json' -d '{"force_swap":true}'
TIP
