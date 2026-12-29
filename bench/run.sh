#!/usr/bin/env bash
# Start the chosen mode, run open-loop load, drain, verify invariants, record results.
set -euo pipefail
# Keep the machine awake for the whole run. The parent is caffeinate.
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=common.sh
source "$ROOT/bench/common.sh"

# Benchmarks run only on AC power. A switch to battery aborts the run.
on_ac_power() {
  pmset -g batt 2>/dev/null | grep -q "AC Power"
}
if ! on_ac_power; then
  echo "bench: refusing to start; pmset does not report AC Power" >&2
  pmset -g batt >&2 || true
  exit 1
fi
if ioreg -r -k AppleClamshellState -d 4 2>/dev/null | grep -q '"AppleClamshellState" = Yes'; then
  echo "bench: refusing to start; lid is closed (AppleClamshellState = Yes)" >&2
  exit 1
fi
export BENCH_POWER_START="$(pmset -g batt | awk 'NR==1 { sub(/^Now drawing from '\''/, ""); sub(/'\''$/, ""); print }')"

SHARDS="${SHARDS:-4}"
BASE_PORT="${BASE_PORT:-50051}"
ACCOUNTS="${ACCOUNTS_PER_SHARD:-1000}"
BALANCE="${STARTING_BALANCE:-10000000}"
RATE="${RATE:-200}"
DURATION="${DURATION:-30s}"
SEED="${SEED:-1}"
PAYER="${PAYER:-zipf}"
ZIPF_S="${ZIPF_S:-1.2}"
HOT_PLACEMENT="${HOT_PLACEMENT:-hashed}"
MIN_AMOUNT="${MIN_AMOUNT:-1}"
MAX_AMOUNT="${MAX_AMOUNT:-100}"
MODE="${MODE:-direct}"
CROSS_SHARD_PCT="${CROSS_SHARD_PCT:-0}"
EPOCH_MS="${EPOCH_MS:-5}"
EPOCH_MAX="${EPOCH_MAX:-4096}"
INJECT_DELAY="${INJECT_DELAY:-0}"
HOT_PLACEMENT="${HOT_PLACEMENT:-hashed}"
TWOPC_PREPARE="${TWOPC_PREPARE:-sequential}"
TWOPC_POLICY="${TWOPC_POLICY:-wait-sorted}"
FSYNC="${FSYNC:-on}"
TWOPC_ESCROW="${TWOPC_ESCROW:-off}"
COORDINATORS="${COORDINATORS:-2}"
LABEL="${LABEL:-day1 baseline}"
# MAX_DRAIN bounds how long loadgen waits for in-flight requests after the
# load window; a run that hits it is recorded as "saturated: did not drain".
MAX_DRAIN="${MAX_DRAIN:-60s}"
# After loadgen and the sequencer/coordinators stop, shards may still be
# applying epochs already sent to them; the checker retries this long.
CHECK_SETTLE_SEC="${CHECK_SETTLE_SEC:-60}"
REQUEST_TIMEOUT="${REQUEST_TIMEOUT:-}"

# Idempotent retries (sequencer mode). The dedupe window must exceed
# RETRY_WINDOW / epoch length; loadgen refuses a window that does not.
RETRY_WINDOW="${RETRY_WINDOW:-10s}"
ATTEMPT_TIMEOUT="${ATTEMPT_TIMEOUT:-2s}"
DEDUPE_EPOCHS="${DEDUPE_EPOCHS:-20000}"
DEDUPE_WINDOW="${DEDUPE_WINDOW:-20s}"
DROP_REPLY_PCT="${DROP_REPLY_PCT:-0}"

# Escrow (sequencer mode). ESCROW is off, static, static-periodic or on.
# HOT_ACCOUNTS names how many of the hottest accounts get a sized starting
# balance; escrow modes also promote them. The sized balances are given to the
# shards and the checker in every mode, "off" included.
ESCROW="${ESCROW:-off}"
HOT_ACCOUNTS="${HOT_ACCOUNTS:-0}"
ESCROW_SLICES="${ESCROW_SLICES:-0}"
REBALANCE_THRESHOLD="${REBALANCE_THRESHOLD:-0.25}"
REBALANCE_EVERY_EPOCHS="${REBALANCE_EVERY_EPOCHS:-200}"
HOT_BALANCES="${HOT_BALANCES:-}"

RESULTS_DIR="${RESULTS_DIR:-$ROOT/bench/results}"
mkdir -p "$RESULTS_DIR"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
RESULT_JSON="$RESULTS_DIR/${TS}.json"
CHECK_JSON="$RESULTS_DIR/${TS}.checker.json"
EPOCH_LOG="$RESULTS_DIR/${TS}.epochs.log"
LOG_DIR="$RESULTS_DIR/${TS}.logs"
mkdir -p "$LOG_DIR"

build() {
  go build -o "$ROOT/bin/shard" ./cmd/shard
  go build -o "$ROOT/bin/loadgen" ./cmd/loadgen
  go build -o "$ROOT/bin/check" ./cmd/check
  go build -o "$ROOT/bin/attach-checker" ./cmd/attach-checker
  go build -o "$ROOT/bin/wait-shards" ./cmd/wait-shards
  go build -o "$ROOT/bin/sequencer" ./cmd/sequencer
  go build -o "$ROOT/bin/coordinator" ./cmd/coordinator
  go build -o "$ROOT/bin/hotbalances" ./cmd/hotbalances
  go build -o "$ROOT/bin/leaderaddr" ./cmd/leaderaddr
}

build

if [[ ( "$MODE" == "sequencer" || "$MODE" == "2pc" ) && "$HOT_ACCOUNTS" -gt 0 && -z "$HOT_BALANCES" ]]; then
  # headroom x expected debits: see loadgen.HotBalances.
  HOT_BALANCES="$("$ROOT/bin/hotbalances" \
    -hot-accounts "$HOT_ACCOUNTS" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
    -payer "$PAYER" -zipf-s "$ZIPF_S" -hot-placement "$HOT_PLACEMENT" -seed "$SEED" \
    -rate "$RATE" -duration "$DURATION" \
    -min-amount "$MIN_AMOUNT" -max-amount "$MAX_AMOUNT")"
  echo "hot balances ($HOT_ACCOUNTS accounts, placement=$HOT_PLACEMENT, seed=$SEED): $HOT_BALANCES"
fi
export MODE SEED HOT_PLACEMENT ESCROW HOT_ACCOUNTS ESCROW_SLICES REBALANCE_THRESHOLD REBALANCE_EVERY_EPOCHS HOT_BALANCES DEDUPE_EPOCHS DEDUPE_WINDOW DROP_REPLY_PCT

trap bench_cleanup EXIT

bench_start_shards "$LOG_DIR"
ADDRS_CSV="$BENCH_ADDRS_CSV"

LOADGEN_ARGS=(
  -addrs "$ADDRS_CSV"
  -num-shards "$SHARDS"
  -accounts-per-shard "$ACCOUNTS"
  -starting-balance "$BALANCE"
  -rate "$RATE"
  -duration "$DURATION"
  -seed "$SEED"
  -payer "$PAYER"
  -zipf-s "$ZIPF_S"
  -hot-placement "$HOT_PLACEMENT"
  -min-amount "$MIN_AMOUNT"
  -max-amount "$MAX_AMOUNT"
  -label "$LABEL"
  -results-dir "$RESULTS_DIR"
  -timestamp "$TS"
  -mode "$MODE"
  -cross-shard-pct "$CROSS_SHARD_PCT"
  -inject-delay "$INJECT_DELAY"
  -epoch-ms "$EPOCH_MS"
  -hot-placement "$HOT_PLACEMENT"
  -twopc-prepare "$TWOPC_PREPARE"
  -twopc-policy "$TWOPC_POLICY"
  -fsync "$FSYNC"
  -fsync-sim-latency "${FSYNC_SIM_LATENCY:-1ms}"
  -twopc-escrow "$TWOPC_ESCROW"
  -wait-mode "${WAIT_MODE:-shard}"
  -max-drain "$MAX_DRAIN"
  -retry-window "$RETRY_WINDOW"
  -attempt-timeout "$ATTEMPT_TIMEOUT"
  -dedupe-epochs "$DEDUPE_EPOCHS"
  -dedupe-window "$DEDUPE_WINDOW"
  -drop-reply-pct "$DROP_REPLY_PCT"
  -escrow "$ESCROW"
  -hot-accounts "$HOT_ACCOUNTS"
  -escrow-slices "$ESCROW_SLICES"
  -rebalance-threshold "$REBALANCE_THRESHOLD"
  -rebalance-every-epochs "$REBALANCE_EVERY_EPOCHS"
  -hot-balances "$HOT_BALANCES"
)
if [[ -n "$REQUEST_TIMEOUT" ]]; then
  LOADGEN_ARGS+=(-request-timeout "$REQUEST_TIMEOUT")
fi

case "$MODE" in
  direct)
    ;;
  sequencer)
    bench_start_sequencer "$LOG_DIR" "$EPOCH_LOG"
    LOADGEN_ARGS+=(-sequencer "$BENCH_SEQUENCER_ADDR")
    ;;
  2pc)
    bench_start_coordinators "$LOG_DIR"
    LOADGEN_ARGS+=(-coordinators "$BENCH_COORD_CSV")
    ;;
  *)
    echo "bench: unknown MODE=$MODE" >&2
    exit 1
    ;;
esac

# Hard wall-clock cap: scheduling window + drain bound + 120s for shutdown
# and the checker. A run that hits it is recorded as aborted even if shards
# are still applying a backlog.
bench_seconds() {
  local v="$1"
  case "$v" in
    *ms) echo $(( (${v%ms} + 999) / 1000 )) ;;
    *s) echo "${v%s}" ;;
    *m) echo $(( ${v%m} * 60 )) ;;
    *) echo "$v" ;;
  esac
}
RUN_CAP_SEC="${RUN_CAP_SEC:-$(( $(bench_seconds "$DURATION") + $(bench_seconds "$MAX_DRAIN") + 120 ))}"
RUN_DEADLINE=$((SECONDS + RUN_CAP_SEC))
ABORTED=0
BATTERY_ABORT=0

echo "Running loadgen mode=$MODE label=$LABEL rate=$RATE duration=$DURATION cross-shard-pct=$CROSS_SHARD_PCT inject-delay=$INJECT_DELAY cap=${RUN_CAP_SEC}s"
LOADGEN_START_NS="$(python3 -c 'import time; print(time.time_ns())')"
echo "$LOADGEN_START_NS" >"$LOG_DIR/loadgen-start.ns"
"$ROOT/bin/loadgen" "${LOADGEN_ARGS[@]}" &
LOADGEN_PID=$!
BENCH_LOADGEN_PIDS+=("$LOADGEN_PID")
FAULT_PID=""
if [[ -n "${FAULT:-}" ]]; then
  (
    sleep "${KILL_AT:-10}"
    event_ns="$(python3 -c 'import time; print(time.time_ns())')"
    case "$FAULT" in
      kill-seq-leader)
        leader="$("$ROOT/bin/leaderaddr" -addrs "$BENCH_SEQUENCER_ADDR")"
        pid="$(bench_pid_on_port "$leader")"
        echo "fault kill-seq-leader addr=$leader pid=$pid unix_nano=$event_ns" | tee -a "$LOG_DIR/fault.log"
        kill -9 "$pid" 2>/dev/null || true
        ;;
      kill-coord)
        pid="${BENCH_EXTRA_PIDS[0]}"
        echo "fault kill-coord pid=$pid unix_nano=$event_ns" | tee -a "$LOG_DIR/fault.log"
        kill -9 "$pid" 2>/dev/null || true
        sleep "${RESTART_AFTER:-5}"
        bench_restart_coordinator "$LOG_DIR" 0
        echo "fault restart-coord unix_nano=$(python3 -c 'import time; print(time.time_ns())')" | tee -a "$LOG_DIR/fault.log"
        ;;
      kill-shard-replica)
        idx="${FAULT_REPLICA:-0}"
        pid="${BENCH_SHARD_PIDS[$idx]}"
        echo "fault kill-shard-replica idx=$idx pid=$pid unix_nano=$event_ns" | tee -a "$LOG_DIR/fault.log"
        kill -9 "$pid" 2>/dev/null || true
        sleep "${RESTART_AFTER:-1}"
        bench_restart_shard_replica "$LOG_DIR" "$idx"
        echo "fault restart-shard-replica idx=$idx unix_nano=$(python3 -c 'import time; print(time.time_ns())')" | tee -a "$LOG_DIR/fault.log"
        ;;
      stop-seq-leader)
        leader="$("$ROOT/bin/leaderaddr" -addrs "$BENCH_SEQUENCER_ADDR")"
        pid="$(bench_pid_on_port "$leader")"
        echo "fault stop-seq-leader addr=$leader pid=$pid unix_nano=$event_ns" | tee -a "$LOG_DIR/fault.log"
        kill -STOP "$pid" 2>/dev/null || true
        sleep "${STOP_FOR:-5}"
        kill -CONT "$pid" 2>/dev/null || true
        echo "fault cont-seq-leader pid=$pid unix_nano=$(python3 -c 'import time; print(time.time_ns())')" | tee -a "$LOG_DIR/fault.log"
        ;;
      *)
        echo "bench: unknown FAULT=$FAULT" >&2
        ;;
    esac
  ) &
  FAULT_PID=$!
fi
while kill -0 "$LOADGEN_PID" 2>/dev/null; do
  if (( SECONDS >= RUN_DEADLINE )); then
    echo "bench: exceeded time cap ${RUN_CAP_SEC}s; stopping loadgen" >&2
    kill -TERM "$LOADGEN_PID" 2>/dev/null || true
    sleep 1
    kill -KILL "$LOADGEN_PID" 2>/dev/null || true
    ABORTED=1
    break
  fi
  if ! on_ac_power; then
    echo "bench: switched to battery; stopping loadgen" >&2
    kill -TERM "$LOADGEN_PID" 2>/dev/null || true
    sleep 1
    kill -KILL "$LOADGEN_PID" 2>/dev/null || true
    ABORTED=1
    BATTERY_ABORT=1
    break
  fi
  sleep 0.2
done
set +e
wait "$LOADGEN_PID"
LOADGEN_RC=$?
set -e
BENCH_LOADGEN_PIDS=()
if [[ -n "${FAULT_PID:-}" ]]; then
  if ! wait "$FAULT_PID"; then
    echo "bench: fault injection failed" >&2
    exit 1
  fi
fi
if (( ABORTED == 0 && LOADGEN_RC != 0 )); then
  exit "$LOADGEN_RC"
fi
if (( BATTERY_ABORT == 0 )) && ! on_ac_power; then
  echo "bench: switched to battery after load" >&2
  ABORTED=1
  BATTERY_ABORT=1
fi

CPU_CSV="$(bench_cpu_csv)"

# Stop everything except the shards before checking, so nothing is still
# submitting or committing while the checker dumps state.
bench_stop_extras
if [[ "$MODE" == "sequencer" ]]; then
  bench_collect_epoch_log "$EPOCH_LOG"
fi

if (( ABORTED )) || [[ ! -f "$RESULT_JSON" ]]; then
  ABORTED=1
  BATTERY_ABORT="$BATTERY_ABORT" python3 - "$RESULT_JSON" "$TS" "$LABEL" "$MODE" "$RATE" "$DURATION" <<'PY'
import json, os, sys
path, ts, label, mode, rate, duration = sys.argv[1:7]
status = "aborted: switched to battery" if os.environ.get("BATTERY_ABORT") == "1" else "aborted: exceeded time cap"
if os.path.exists(path):
    with open(path) as f:
        rec = json.load(f)
    rec.setdefault("metrics", {})["status"] = status
else:
    rec = {
        "timestamp": ts,
        "label": label,
        "config": {"mode": mode, "rate_per_sec": float(rate), "duration": duration},
        "metrics": {"status": status},
        "power": {"source": "unknown", "start": os.environ.get("BENCH_POWER_START", "")},
    }
with open(path, "w") as f:
    json.dump(rec, f, indent=2)
    f.write("\n")
PY
fi

CHECK_ARGS=(
  -addrs "$ADDRS_CSV"
  -num-shards "$SHARDS"
  -accounts-per-shard "$ACCOUNTS"
  -starting-balance "$BALANCE"
  -mode "$MODE"
  -json-out "$CHECK_JSON"
)
if [[ "$MODE" == "sequencer" ]]; then
  CHECK_ARGS+=(-epoch-log "$EPOCH_LOG" -dedupe-epochs "$DEDUPE_EPOCHS" -dedupe-window "$DEDUPE_WINDOW" -shard-replicas "${SHARD_REPLICAS:-3}")
fi
if [[ "$MODE" == "2pc" ]]; then
  twopc_logs=""
  for ((i = 0; i < SHARDS; i++)); do
    if [[ -n "$twopc_logs" ]]; then twopc_logs+=","; fi
    twopc_logs+="${LOG_DIR}/shard-${i}.2pc.log"
  done
  CHECK_ARGS+=(-twopc-logs "$twopc_logs")
fi
if [[ -n "$HOT_BALANCES" ]]; then
  CHECK_ARGS+=(-hot-balances "$HOT_BALANCES" -hot-placement "$HOT_PLACEMENT" -seed "$SEED")
fi

# Sequencer payee credits for epochs already sent can still be in flight
# between shards, so retry the checker until the shards settle.
CHECK_FAIL=1
deadline=$((SECONDS + CHECK_SETTLE_SEC))
if (( deadline > RUN_DEADLINE )); then
  deadline=$RUN_DEADLINE
fi
while (( SECONDS <= deadline )); do
  if ! on_ac_power; then
    echo "bench: switched to battery during checker" >&2
    ABORTED=1
    BATTERY_ABORT=1
    break
  fi
  check_out="$("$ROOT/bin/check" "${CHECK_ARGS[@]}" 2>&1)"
  check_rc=$?
  printf '%s\n' "$check_out"
  if [[ "$check_rc" -eq 0 ]]; then
    CHECK_FAIL=0
    break
  fi
  # Retry only while shards are still settling or a dump RPC failed.
  # A stable I3/I5 mismatch will not heal, and retrying it exhausts ports.
  if ! printf '%s\n' "$check_out" | grep -Eq 'connection error|Unavailable|i/o timeout|DeadlineExceeded|missing from dump'; then
    break
  fi
  sleep 0.2
done
if (( SECONDS >= RUN_DEADLINE )); then
  ABORTED=1
  echo "bench: exceeded time cap ${RUN_CAP_SEC}s during checker" >&2
fi
if [[ "$CHECK_FAIL" -ne 0 && "$ABORTED" -eq 0 ]]; then
  "$ROOT/bin/check" "${CHECK_ARGS[@]}" || true
fi
if (( ABORTED )) && [[ -f "$RESULT_JSON" ]]; then
  BATTERY_ABORT="$BATTERY_ABORT" python3 - "$RESULT_JSON" <<'PY'
import json, os, sys
path = sys.argv[1]
with open(path) as f:
    rec = json.load(f)
status = "aborted: switched to battery" if os.environ.get("BATTERY_ABORT") == "1" else "aborted: exceeded time cap"
rec.setdefault("metrics", {})["status"] = status
with open(path, "w") as f:
    json.dump(rec, f, indent=2)
    f.write("\n")
PY
fi

CPU_ARGS=()
if [[ -n "$CPU_CSV" ]]; then
  CPU_ARGS=(-cpu "$CPU_CSV")
fi
if [[ -f "$CHECK_JSON" ]]; then
  "$ROOT/bin/attach-checker" -result "$RESULT_JSON" -checker-json "$CHECK_JSON" ${CPU_ARGS[@]+"${CPU_ARGS[@]}"}
else
  ATTACH_ARGS=(-result "$RESULT_JSON" ${CPU_ARGS[@]+"${CPU_ARGS[@]}"})
  if [[ "$CHECK_FAIL" -ne 0 ]]; then
    ATTACH_ARGS+=(-fail)
  fi
  "$ROOT/bin/attach-checker" "${ATTACH_ARGS[@]}"
fi

echo "result file: $RESULT_JSON"
if (( ABORTED )); then
  if (( BATTERY_ABORT )); then
    echo "aborted: switched to battery" >&2
  else
    echo "aborted: exceeded time cap" >&2
  fi
  exit 1
fi
if [[ "$CHECK_FAIL" -ne 0 ]]; then
  exit 1
fi
