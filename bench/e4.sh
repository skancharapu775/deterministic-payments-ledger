#!/usr/bin/env bash
# E4 failure comparison and Calvin-only fault tests.
# Retries stay on. Results are never deleted.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
  echo "e4: pmset does not report AC Power" >&2
  pmset -g batt >&2 || true
  exit 1
fi
if ioreg -r -k AppleClamshellState -d 4 2>/dev/null | grep -q '"AppleClamshellState" = Yes'; then
  echo "e4: lid is closed" >&2
  exit 1
fi

OUT="${OUT:-$ROOT/bench/results/e4-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

newest_result() {
  python3 - "$OUT" <<'PY'
import glob, os, sys
d = sys.argv[1]
files = [p for p in glob.glob(d + "/*.json") if not p.endswith(".checker.json")]
files.sort(key=os.path.getmtime)
print(files[-1] if files else "")
PY
}

run_one() {
  local label="$1"
  shift
  echo "=== $label ==="
  set +e
  env "$@" LABEL="$label" RESULTS_DIR="$OUT" ./bench/run.sh
  local rc=$?
  set -e
  local result
  result="$(newest_result)"
  if [[ -z "$result" ]] || ! python3 - "$result" <<'PY'
import json, sys
rec = json.load(open(sys.argv[1]))
sys.exit(0 if rec.get("timestamp") and rec.get("metrics") else 1)
PY
  then
    echo "no result for $label rc=$rc" >&2
    return 1
  fi
  if (( rc != 0 )); then
    echo "run failed for $label rc=$rc result=$result" >&2
    python3 "$ROOT/bench/e4_summarize.py" "$result" >>"$SUMMARY" || true
    return 1
  fi
  python3 "$ROOT/bench/e4_summarize.py" "$result" >>"$SUMMARY"
  python3 - "$result" <<'PY'
import json, sys
rec = json.load(open(sys.argv[1]))
print(rec["label"], rec["metrics"].get("status"), "checker", (rec.get("checker") or {}).get("pass"), "unknown", rec["metrics"].get("unknown_outcomes"))
PY
}

# Replicated Calvin and 2PC both keep p99 under 100 ms at 2k/s on Zipf and
# uniform. 4k/s already misses that bar on replicated Calvin, and 8k/s 2PC
# Zipf drains in 7.5s. E4 uses 2k/s.
PHASE="${PHASE:-all}"

if [[ "$PHASE" == "smoke" || "$PHASE" == "all" ]]; then
  run_one "raft smoke" MODE=sequencer CROSS_SHARD_PCT=50 INJECT_DELAY=500us \
    FSYNC=sim FSYNC_SIM_LATENCY=1ms WAIT_MODE=account ESCROW=off HOT_ACCOUNTS=10 \
    DURATION=5s RATE=500 SEED=1 RETRY_WINDOW=0s PAYER=zipf ZIPF_S=1.2
fi

if [[ "$PHASE" == "e4" || "$PHASE" == "all" ]]; then
  for seed in 1 2 3; do
    run_one "e4 calvin zipf 2k s${seed}" \
      MODE=sequencer PAYER=zipf ZIPF_S=1.2 RATE=2000 SEED="$seed" DURATION=40s \
      CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
      WAIT_MODE=account ESCROW=on TWOPC_ESCROW=on HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed \
      RETRY_WINDOW=10s ATTEMPT_TIMEOUT=2s MAX_DRAIN=30s \
      FAULT=kill-seq-leader KILL_AT=10
    run_one "e4 2pc zipf 2k s${seed}" \
      MODE=2pc PAYER=zipf ZIPF_S=1.2 RATE=2000 SEED="$seed" DURATION=40s \
      CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
      TWOPC_PREPARE=parallel TWOPC_POLICY=wait-die TWOPC_ESCROW=on ESCROW=off \
      HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed \
      RETRY_WINDOW=10s ATTEMPT_TIMEOUT=2s MAX_DRAIN=30s \
      FAULT=kill-coord KILL_AT=10 RESTART_AFTER=5
    run_one "e4 calvin uniform 2k s${seed}" \
      MODE=sequencer PAYER=uniform RATE=2000 SEED="$seed" DURATION=40s \
      CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
      WAIT_MODE=account ESCROW=on TWOPC_ESCROW=on HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed \
      RETRY_WINDOW=10s ATTEMPT_TIMEOUT=2s MAX_DRAIN=30s \
      FAULT=kill-seq-leader KILL_AT=10
    run_one "e4 2pc uniform 2k s${seed}" \
      MODE=2pc PAYER=uniform RATE=2000 SEED="$seed" DURATION=40s \
      CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
      TWOPC_PREPARE=parallel TWOPC_POLICY=wait-die TWOPC_ESCROW=on ESCROW=off \
      HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed \
      RETRY_WINDOW=10s ATTEMPT_TIMEOUT=2s MAX_DRAIN=30s \
      FAULT=kill-coord KILL_AT=10 RESTART_AFTER=5
  done
fi

if [[ "$PHASE" == "calvin-faults" || "$PHASE" == "all" ]]; then
  run_one "calvin-only kill shard replica" \
    MODE=sequencer PAYER=zipf ZIPF_S=1.2 RATE=2000 SEED=1 DURATION=20s \
    CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
    WAIT_MODE=account ESCROW=off HOT_ACCOUNTS=10 RETRY_WINDOW=10s \
    FAULT=kill-shard-replica KILL_AT=8 RESTART_AFTER=1 FAULT_REPLICA=0
  run_one "calvin-only stop leader 5s" \
    MODE=sequencer PAYER=zipf ZIPF_S=1.2 RATE=2000 SEED=1 DURATION=20s \
    CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
    WAIT_MODE=account ESCROW=off HOT_ACCOUNTS=10 RETRY_WINDOW=10s \
    FAULT=stop-seq-leader KILL_AT=8 STOP_FOR=5
fi

echo "E4 DONE out=$OUT"
