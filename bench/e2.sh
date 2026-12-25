#!/usr/bin/env bash
# E2: escrow for hot accounts. Sequencer mode, 50% cross-shard, 500us delay,
# 20k/s for 30s, seed 1. Payers are uniform and Zipf 1.1/1.2/1.5/2.0; escrow
# modes are off, static, static-periodic and on, with K=10 hot accounts.
#
# The hot accounts' starting balances are sized to 1.2x their expected debits
# (see loadgen.HotBalances) and are the same in every mode, "off" included, so
# the modes are compared on the same money.
#
# ONLY="zipf1.2" limits the sweep to one payer setting. LABEL_SUFFIX is
# appended to every label, for runs at a different rate (RATE=6000
# LABEL_SUFFIX=" 6k").
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

RATE="${RATE:-20000}"
DURATION="${DURATION:-30s}"
SEED="${SEED:-1}"
HOT_ACCOUNTS="${HOT_ACCOUNTS:-10}"
HOT_PLACEMENT="${HOT_PLACEMENT:-hashed}"
RETRY_WINDOW="${RETRY_WINDOW:-0s}"
ONLY="${ONLY:-}"
LABEL_SUFFIX="${LABEL_SUFFIX:-}"
MODES="${MODES:-off static static-periodic on}"

run_one() {
  local payer="$1" zipf="$2" tag="$3" esc="$4"
  local label="escrow-idempotency ${esc} ${tag}${LABEL_SUFFIX}"
  echo "========== $label =========="
  MODE=sequencer CROSS_SHARD_PCT=50 INJECT_DELAY=500us \
    RATE="$RATE" DURATION="$DURATION" SEED="$SEED" \
    PAYER="$payer" ZIPF_S="$zipf" HOT_PLACEMENT="$HOT_PLACEMENT" \
    ESCROW="$esc" HOT_ACCOUNTS="$HOT_ACCOUNTS" \
    RETRY_WINDOW="$RETRY_WINDOW" \
    LABEL="$label" "$ROOT/bench/run.sh"
}

for spec in "uniform:1.2:uniform" "zipf:1.1:zipf1.1" "zipf:1.2:zipf1.2" "zipf:1.5:zipf1.5" "zipf:2.0:zipf2.0"; do
  payer="${spec%%:*}"
  rest="${spec#*:}"
  zipf="${rest%%:*}"
  tag="${rest##*:}"
  if [[ -n "$ONLY" && "$ONLY" != "$tag" ]]; then
    continue
  fi
  for esc in $MODES; do
    run_one "$payer" "$zipf" "$tag" "$esc"
  done
done

echo "E2 finished."
