#!/usr/bin/env bash
# Post-fix A4 durability diagnostics, same points as the pre-fix A1 runs.
# Labels mark these runs as post-fix. Results are never overwritten.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

DURATION="${DURATION:-15s}"
OUT="${OUT:-$ROOT/bench/results/a4-postfix-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"

newest_result() {
  python3 - <<'PY'
import glob, os
files = [p for p in glob.glob("bench/results/*.json") if not p.endswith(".checker.json")]
files.sort(key=os.path.getmtime)
print(files[-1] if files else "")
PY
}

grab_profile() {
  local url="$1" dest="$2"
  local tmp="${dest}.tmp"
  if curl -fsS --max-time 5 "$url" -o "$tmp"; then
    mv "$tmp" "$dest"
    return 0
  fi
  rm -f "$tmp"
  return 1
}

run_one() {
  local label="$1"
  local mode="$2"
  local rate="$3"
  local prepare="${4:-}"
  local policy="${5:-}"
  local escrow="${6:-off}"
  local safe="${label// /_}"
  local pprof_shard="127.0.0.1:6070"
  local pprof_coord=""
  if [[ "$mode" == "2pc" ]]; then
    pprof_coord="127.0.0.1:6071"
  fi

  echo "=== $label ==="
  local before
  before="$(newest_result)"

  LABEL="$label" MODE="$mode" RATE="$rate" DURATION="$DURATION" SEED=1 \
    PAYER=zipf ZIPF_S=1.2 HOT_PLACEMENT=hashed HOT_ACCOUNTS=10 \
    CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=on RETRY_WINDOW=0s \
    ESCROW=off TWOPC_ESCROW="$escrow" \
    TWOPC_PREPARE="${prepare:-sequential}" TWOPC_POLICY="${policy:-wait-sorted}" \
    SHARD_PPROF="$pprof_shard" COORD_PPROF="$pprof_coord" \
    ./bench/run.sh >"$OUT/${safe}.run.log" 2>&1 &
  local run_pid=$!

  local grabbed_shard=0 grabbed_coord=0
  while kill -0 "$run_pid" 2>/dev/null; do
    if grab_profile "http://${pprof_shard}/debug/pprof/block" "$OUT/${safe}.shard0.block"; then
      grabbed_shard=1
    fi
    if [[ -n "$pprof_coord" ]] && grab_profile "http://${pprof_coord}/debug/pprof/block" "$OUT/${safe}.coordinator0.block"; then
      grabbed_coord=1
    fi
    sleep 2
  done
  set +e
  wait "$run_pid"
  local rc=$?
  set -e
  echo "run exit $rc shard_profile=$grabbed_shard coord_profile=$grabbed_coord label=$label"

  local result
  result="$(newest_result)"
  if [[ -z "$result" || "$result" == "$before" ]]; then
    echo "bench: no new result for $label" >&2
    return 1
  fi
  local ts
  ts="$(basename "$result" .json)"
  mkdir -p "$OUT/$ts"
  cp "$result" "$OUT/$ts/result.json"
  [[ -f "bench/results/${ts}.checker.json" ]] && cp "bench/results/${ts}.checker.json" "$OUT/$ts/"
  [[ -d "bench/results/${ts}.logs" ]] && cp -R "bench/results/${ts}.logs" "$OUT/$ts/logs"
  [[ -f "bench/results/${ts}.epochs.log.stats.json" ]] && cp "bench/results/${ts}.epochs.log.stats.json" "$OUT/$ts/"
  cp "bench/results/${ts}.logs/"*.stats.json "$OUT/$ts/" 2>/dev/null || true
  cp "bench/results/${ts}.logs/"*.restarts.json "$OUT/$ts/" 2>/dev/null || true
  [[ -f "$OUT/${safe}.shard0.block" ]] && cp "$OUT/${safe}.shard0.block" "$OUT/$ts/shard0.block"
  [[ -f "$OUT/${safe}.coordinator0.block" ]] && cp "$OUT/${safe}.coordinator0.block" "$OUT/$ts/coordinator0.block"
  echo "$ts $label rc=$rc" >>"$OUT/timestamps.txt"
  echo "saved $ts"
}

# Required A1 points, then the comparisons that need restart counts.
run_one "post-fix A1 2pc parallel no-wait escrow-off 3k" 2pc 3000 parallel no-wait off
run_one "post-fix A1 sequencer escrow-off 8k" sequencer 8000
run_one "post-fix A1 2pc sequential wait-sorted escrow-off 3k" 2pc 3000 sequential wait-sorted off
run_one "post-fix A1 2pc parallel wait-die escrow-off 3k" 2pc 3000 parallel wait-die off
run_one "post-fix A1 2pc parallel no-wait escrow-on 3k" 2pc 3000 parallel no-wait on

echo "A4 POST-FIX DIAG DONE out=$OUT"
