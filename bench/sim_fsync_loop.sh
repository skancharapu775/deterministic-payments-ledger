#!/usr/bin/env bash
# Restart sim-fsync sweeps until they finish or AC power is lost.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${OUT:-$ROOT/bench/results/sim-fsync-$(date -u +%Y%m%dT%H%M%SZ)}"
PHASE="${PHASE:-sweep}"
mkdir -p "$OUT"
LOG="${LOG:-/tmp/sim_fsync.log}"
while pmset -g batt 2>/dev/null | grep -q "AC Power"; do
  if OUT="$OUT" PHASE="$PHASE" "$ROOT/bench/sim_fsync.sh" >>"$LOG" 2>&1; then
  echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) sim-fsync loop finished out=$OUT phase=$PHASE" >>"$LOG"
    exit 0
  fi
  echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) sim-fsync exited $?, retrying in 10s" >>"$LOG"
  sleep 10
done
echo "sim-fsync-loop: not on AC power" >>"$LOG"
exit 1