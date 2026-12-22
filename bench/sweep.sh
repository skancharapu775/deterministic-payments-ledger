#!/usr/bin/env bash
# Rate sweep + low-balance runs (day 1). Each invocation of run.sh gets a fresh timestamp.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

DURATION="${DURATION:-30s}"
SEED="${SEED:-1}"
PAYER="${PAYER:-zipf}"
ZIPF_S="${ZIPF_S:-1.2}"

sweep_rate() {
  local label="$1"
  local rate="$2"
  echo "========== LABEL=$label RATE=$rate =========="
  DURATION="$DURATION" RATE="$rate" SEED="$SEED" PAYER="$PAYER" ZIPF_S="$ZIPF_S" \
    LABEL="$label" "$ROOT/bench/run.sh"
}

for spec in \
  "day1 sweep 500:500" \
  "day1 sweep 1k:1000" \
  "day1 sweep 2k:2000" \
  "day1 sweep 5k:5000" \
  "day1 sweep 10k:10000" \
  "day1 sweep 20k:20000"; do
  label="${spec%%:*}"
  rate="${spec##*:}"
  sweep_rate "$label" "$rate"
done

echo "========== low-balance =========="
DURATION="$DURATION" RATE="${LOW_BALANCE_RATE:-200}" SEED="$SEED" PAYER="$PAYER" ZIPF_S="$ZIPF_S" \
  STARTING_BALANCE="${LOW_BALANCE_CENTS:-1000}" \
  LABEL="day1 low-balance" "$ROOT/bench/run.sh"

echo "All sweep and low-balance runs finished."