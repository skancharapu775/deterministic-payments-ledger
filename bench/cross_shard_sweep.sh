#!/usr/bin/env bash
# Cross-shard sweep for sequencer and 2PC at 20k/s.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

DURATION="${DURATION:-30s}"
RATE="${RATE:-20000}"
SEED="${SEED:-1}"
PAYER="${PAYER:-zipf}"
ZIPF_S="${ZIPF_S:-1.2}"
EPOCH_MS="${EPOCH_MS:-5}"

run_one() {
  local mode="$1"
  local short="$2"
  local pct="$3"
  local delay="$4"
  local delay_tag="$5"
  local label="cross-shard-sequencer ${short} ${pct}pct ${delay_tag}"
  echo "========== $label =========="
  MODE="$mode" CROSS_SHARD_PCT="$pct" INJECT_DELAY="$delay" \
    DURATION="$DURATION" RATE="$RATE" SEED="$SEED" PAYER="$PAYER" ZIPF_S="$ZIPF_S" \
    EPOCH_MS="$EPOCH_MS" LABEL="$label" "$ROOT/bench/run.sh"
}

for delay_spec in "0:d0" "500us:d500"; do
  delay="${delay_spec%%:*}"
  delay_tag="${delay_spec##*:}"
  for pct in 0 25 50 75 100; do
    run_one sequencer seq "$pct" "$delay" "$delay_tag"
    run_one 2pc 2pc "$pct" "$delay" "$delay_tag"
  done
done

echo "Cross-shard sweep finished."
