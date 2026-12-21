#!/usr/bin/env bash
# Start shards, run open-loop load, verify invariants, record results.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

SHARDS="${SHARDS:-4}"
BASE_PORT="${BASE_PORT:-50051}"
ACCOUNTS="${ACCOUNTS_PER_SHARD:-1000}"
BALANCE="${STARTING_BALANCE:-10000000}"
RATE="${RATE:-200}"
DURATION="${DURATION:-30s}"
SEED="${SEED:-1}"
PAYER="${PAYER:-zipf}"
ZIPF_S="${ZIPF_S:-1.2}"
MIN_AMOUNT="${MIN_AMOUNT:-1}"
MAX_AMOUNT="${MAX_AMOUNT:-100}"
LABEL="${LABEL:-day1 baseline}"

RESULTS_DIR="$ROOT/bench/results"
mkdir -p "$RESULTS_DIR"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
RESULT_JSON="$RESULTS_DIR/${TS}.json"
CHECK_JSON="$RESULTS_DIR/${TS}.checker.json"

build() {
  go build -o "$ROOT/bin/shard" ./cmd/shard
  go build -o "$ROOT/bin/loadgen" ./cmd/loadgen
  go build -o "$ROOT/bin/check" ./cmd/check
  go build -o "$ROOT/bin/attach-checker" ./cmd/attach-checker
}

build

PIDS=()
ADDRS=()
cleanup() {
  if [[ ${#PIDS[@]} -gt 0 ]]; then
    for pid in "${PIDS[@]}"; do
      kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
  fi
}
trap cleanup EXIT

for ((i=0; i<SHARDS; i++)); do
  port=$((BASE_PORT + i))
  addr="127.0.0.1:${port}"
  ADDRS+=("$addr")
  "$ROOT/bin/shard" \
    -shard-id "$i" \
    -num-shards "$SHARDS" \
    -accounts-per-shard "$ACCOUNTS" \
    -starting-balance "$BALANCE" \
    -addr "$addr" \
    >"$RESULTS_DIR/shard-${i}.log" 2>&1 &
  PIDS+=("$!")
done

ADDRS_CSV=$(IFS=,; echo "${ADDRS[*]}")

# Wait for gRPC listeners.
sleep 0.5

echo "Running loadgen label=$LABEL rate=$RATE duration=$DURATION payer=$PAYER zipf-s=$ZIPF_S"
"$ROOT/bin/loadgen" \
  -addrs "$ADDRS_CSV" \
  -num-shards "$SHARDS" \
  -accounts-per-shard "$ACCOUNTS" \
  -starting-balance "$BALANCE" \
  -rate "$RATE" \
  -duration "$DURATION" \
  -seed "$SEED" \
  -payer "$PAYER" \
  -zipf-s "$ZIPF_S" \
  -min-amount "$MIN_AMOUNT" \
  -max-amount "$MAX_AMOUNT" \
  -label "$LABEL" \
  -results-dir "$RESULTS_DIR" \
  -timestamp "$TS"

CHECK_FAIL=0
if ! "$ROOT/bin/check" \
  -addrs "$ADDRS_CSV" \
  -num-shards "$SHARDS" \
  -accounts-per-shard "$ACCOUNTS" \
  -starting-balance "$BALANCE" \
  -json-out "$CHECK_JSON"; then
  CHECK_FAIL=1
fi

if [[ -f "$CHECK_JSON" ]]; then
  "$ROOT/bin/attach-checker" -result "$RESULT_JSON" -checker-json "$CHECK_JSON"
else
  ATTACH_ARGS=(-result "$RESULT_JSON")
  if [[ "$CHECK_FAIL" -ne 0 ]]; then
    ATTACH_ARGS+=(-fail)
  fi
  "$ROOT/bin/attach-checker" "${ATTACH_ARGS[@]}"
fi

echo "result file: $RESULT_JSON"
if [[ "$CHECK_FAIL" -ne 0 ]]; then
  exit 1
fi