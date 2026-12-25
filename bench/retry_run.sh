#!/usr/bin/env bash
# One retry run: escrow on, Zipf 1.2, 5% of replies dropped after the payment
# was applied. The load generator times out, retries with the same key, and the
# payer shard answers from its idempotency table. The checker's I5 and I3 then
# show that nothing applied twice.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

MODE=sequencer CROSS_SHARD_PCT=50 INJECT_DELAY=500us \
  RATE="${RATE:-20000}" DURATION="${DURATION:-30s}" SEED="${SEED:-1}" \
  PAYER=zipf ZIPF_S=1.2 \
  ESCROW=on HOT_ACCOUNTS="${HOT_ACCOUNTS:-10}" \
  DROP_REPLY_PCT=5 \
  LABEL="escrow-idempotency on zipf1.2 drop5" "$ROOT/bench/run.sh"
