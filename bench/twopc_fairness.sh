#!/usr/bin/env bash
# Hashed Zipf 1.2 knee sweeps for the 2PC variants and the sequencer.
# Stops a series at the first saturated point. Run under caffeinate via run.sh.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

DURATION="${DURATION:-15s}"
CROSS_SHARD_PCT=50
INJECT_DELAY=500us
PAYER=zipf
ZIPF_S=1.2
HOT_PLACEMENT=hashed
FSYNC=on
RATES=(6000 8000 10000 12000 16000)

run_one() {
  local label="$1"
  echo "=== $label ==="
  LABEL="$label" DURATION="$DURATION" CROSS_SHARD_PCT="$CROSS_SHARD_PCT" \
    INJECT_DELAY="$INJECT_DELAY" PAYER="$PAYER" ZIPF_S="$ZIPF_S" \
    HOT_PLACEMENT="$HOT_PLACEMENT" FSYNC="$FSYNC" \
    MODE="$MODE" RATE="$RATE" SEED="$SEED" \
    TWOPC_PREPARE="${TWOPC_PREPARE:-sequential}" TWOPC_POLICY="${TWOPC_POLICY:-wait-sorted}" \
    ./bench/run.sh
}

saturated() {
  local latest
  latest="$(ls -t bench/results/*.json | head -1)"
  python3 - "$latest" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
status = d.get("metrics", {}).get("status", "")
print(status)
sys.exit(0 if status.startswith("saturated") else 1)
PY
}

sweep() {
  local prefix="$1"
  for RATE in "${RATES[@]}"; do
    run_one "$prefix ${RATE}"
    if saturated; then
      echo "STOP $prefix at $RATE"
      break
    fi
  done
}

SEED="${SEED:-1}"
MODE=2pc TWOPC_PREPARE=sequential TWOPC_POLICY=wait-sorted sweep "twopc-fairness 2pc sequential wait-sorted s${SEED}"
MODE=2pc TWOPC_PREPARE=parallel TWOPC_POLICY=no-wait sweep "twopc-fairness 2pc parallel no-wait s${SEED}"
MODE=2pc TWOPC_PREPARE=parallel TWOPC_POLICY=wait-die sweep "twopc-fairness 2pc parallel wait-die s${SEED}"
MODE=sequencer sweep "twopc-fairness sequencer s${SEED}"
echo "TWOPC FAIRNESS SWEEP DONE seed=${SEED}"
