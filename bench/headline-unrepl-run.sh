#!/usr/bin/env bash
# Unreplicated Calvin: one sequencer, one process per shard.
# Current main defaults bench/run.sh sequencer mode to Raft, so this harness
# starts the unreplicated sequencer the binary still supports (--id 0).
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"

if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
  echo "unrepl: not on AC Power" >&2
  exit 1
fi
if ioreg -r -k AppleClamshellState -d 4 2>/dev/null | grep -q '"AppleClamshellState" = Yes'; then
  echo "unrepl: lid is closed" >&2
  exit 1
fi

RATE="${RATE:?}"
SEED="${SEED:?}"
PAYER="${PAYER:?}"
DURATION="${DURATION:-15s}"
MAX_DRAIN="${MAX_DRAIN:-20s}"
LAT="${FSYNC_SIM_LATENCY:-1ms}"
ESCROW="${ESCROW:-on}"
FIXED_EPOCHS="${FIXED_EPOCHS:-0}"
LABEL="${LABEL:?}"
RESULTS_DIR="${RESULTS_DIR:?}"
mkdir -p "$RESULTS_DIR"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
RESULT_JSON="$RESULTS_DIR/${TS}.json"
CHECK_JSON="$RESULTS_DIR/${TS}.checker.json"
EPOCH_LOG="$RESULTS_DIR/${TS}.epochs.log"
LOG_DIR="$RESULTS_DIR/${TS}.logs"
mkdir -p "$LOG_DIR"

go build -o "$ROOT/bin/shard" ./cmd/shard
go build -o "$ROOT/bin/loadgen" ./cmd/loadgen
go build -o "$ROOT/bin/sequencer" ./cmd/sequencer
go build -o "$ROOT/bin/check" ./cmd/check
go build -o "$ROOT/bin/attach-checker" ./cmd/attach-checker
go build -o "$ROOT/bin/wait-shards" ./cmd/wait-shards
go build -o "$ROOT/bin/hotbalances" ./cmd/hotbalances

SHARDS=4
ACCOUNTS=1000
ADDRS=()
PIDS=()
cleanup() {
  local pid
  for pid in "${PIDS[@]+"${PIDS[@]}"}"; do
    kill "$pid" 2>/dev/null || true
  done
  sleep 0.2
  for pid in "${PIDS[@]+"${PIDS[@]}"}"; do
    kill -9 "$pid" 2>/dev/null || true
  done
  pkill -9 -f "$ROOT/bin/shard" 2>/dev/null || true
  pkill -9 -f "$ROOT/bin/sequencer" 2>/dev/null || true
  pkill -9 -f "$ROOT/bin/loadgen" 2>/dev/null || true
}
trap cleanup EXIT

pkill -9 -f "$ROOT/bin/shard" 2>/dev/null || true
pkill -9 -f "$ROOT/bin/sequencer" 2>/dev/null || true
pkill -9 -f "$ROOT/bin/loadgen" 2>/dev/null || true
sleep 0.3

HOT_BALANCES="$("$ROOT/bin/hotbalances" \
  -hot-accounts 10 -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
  -payer "$PAYER" -zipf-s 1.2 -hot-placement hashed -seed "$SEED" \
  -rate "$RATE" -duration "$DURATION")"
echo "hot balances (10 accounts, placement=hashed, seed=$SEED): $HOT_BALANCES"

for ((i = 0; i < SHARDS; i++)); do
  addr="127.0.0.1:$((50051 + i))"
  ADDRS+=("$addr")
done
ADDRS_CSV=$(IFS=,; echo "${ADDRS[*]}")

rebalance=()
if [[ "$ESCROW" == "on" ]]; then
  rebalance=(-rebalance-threshold 0.25)
fi

for ((i = 0; i < SHARDS; i++)); do
  "$ROOT/bin/shard" \
    -shard-id "$i" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
    -starting-balance 10000000 -addr "${ADDRS[$i]}" \
    -mode sequencer -inject-delay 500us -fsync sim -fsync-sim-latency "$LAT" \
    -shard-addrs "$ADDRS_CSV" -dedupe-epochs 20000 -dedupe-window 20s -wait-mode account \
    -shard-replicas 1 -replica-id 0 -sequencer-addrs 127.0.0.1:50081 \
    -hot-balances "$HOT_BALANCES" -hot-placement hashed -seed "$SEED" \
    "${rebalance[@]+"${rebalance[@]}"}" \
    >"$LOG_DIR/shard-${i}.log" 2>&1 &
  PIDS+=("$!")
done

if ! "$ROOT/bin/wait-shards" -addrs "$ADDRS_CSV" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" -timeout 45s; then
  echo "unrepl: shards failed" >&2
  exit 1
fi

seq_args=(
  -addr 127.0.0.1:50081
  -shard-addrs "$ADDRS_CSV" -num-shards "$SHARDS" -shard-replicas 1
  -epoch-ms 5 -epoch-max 4096 -log "$EPOCH_LOG"
  -inject-delay 500us -escrow "$ESCROW" -hot-accounts 10
  -accounts-per-shard "$ACCOUNTS" -hot-placement hashed -seed "$SEED"
  -fsync sim -fsync-sim-latency "$LAT"
)
if [[ "$FIXED_EPOCHS" == "1" ]]; then
  seq_args+=(-fixed-epochs)
fi
"$ROOT/bin/sequencer" "${seq_args[@]}" >"$LOG_DIR/sequencer.log" 2>&1 &
PIDS+=("$!")

for i in $(seq 1 50); do
  if nc -z 127.0.0.1 50081 2>/dev/null; then
    break
  fi
  sleep 0.1
done

echo "Running loadgen mode=sequencer unreplicated label=$LABEL rate=$RATE duration=$DURATION lat=$LAT escrow=$ESCROW"
"$ROOT/bin/loadgen" \
  -addrs "$ADDRS_CSV" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
  -starting-balance 10000000 -rate "$RATE" -duration "$DURATION" -seed "$SEED" \
  -payer "$PAYER" -zipf-s 1.2 -hot-placement hashed \
  -label "$LABEL" -results-dir "$RESULTS_DIR" -timestamp "$TS" \
  -mode sequencer -cross-shard-pct 50 -inject-delay 500us -epoch-ms 5 \
  -fsync sim -fsync-sim-latency "$LAT" -wait-mode account -max-drain "$MAX_DRAIN" \
  -retry-window 0s -dedupe-window 20s -escrow "$ESCROW" -hot-accounts 10 -hot-balances "$HOT_BALANCES" \
  -sequencer 127.0.0.1:50081

kill "${PIDS[${#PIDS[@]}-1]}" 2>/dev/null || true
sleep 0.3

CHECK_ARGS=(
  -addrs "$ADDRS_CSV" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS"
  -starting-balance 10000000 -mode sequencer -json-out "$CHECK_JSON"
  -epoch-log "$EPOCH_LOG" -dedupe-epochs 20000 -dedupe-window 20s -shard-replicas 1
  -hot-balances "$HOT_BALANCES" -hot-placement hashed -seed "$SEED"
)
ok=0
for i in $(seq 1 60); do
  if "$ROOT/bin/check" "${CHECK_ARGS[@]}" >"$LOG_DIR/check.out" 2>&1; then
    ok=1
    break
  fi
  sleep 0.2
done
if [[ "$ok" -eq 1 && -f "$CHECK_JSON" ]]; then
  cat "$LOG_DIR/check.out"
  "$ROOT/bin/attach-checker" -result "$RESULT_JSON" -checker-json "$CHECK_JSON"
else
  echo "unrepl: checker failed" >&2
  cat "$LOG_DIR/check.out" >&2 || true
  "$ROOT/bin/attach-checker" -result "$RESULT_JSON" -fail || true
  exit 1
fi
echo "RESULT $RESULT_JSON"
