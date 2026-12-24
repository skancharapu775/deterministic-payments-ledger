#!/usr/bin/env bash
# Find scheduled rate ceiling: stop when completion throughput < CEILING_RATIO * target
# (completion throughput = completed/elapsed; elapsed derived from ok/throughput_ok).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

DURATION="${DURATION:-30s}"
SEED="${SEED:-1}"
ZIPF_S="${ZIPF_S:-1.2}"
CEILING_RATIO="${CEILING_RATIO:-0.95}"

RATES=(25000 30000 35000 40000 45000 50000 60000 70000 80000 100000 120000 150000)

build_once() {
  go build -o "$ROOT/bin/shard" ./cmd/shard
  go build -o "$ROOT/bin/loadgen" ./cmd/loadgen
  go build -o "$ROOT/bin/check" ./cmd/check
  go build -o "$ROOT/bin/attach-checker" ./cmd/attach-checker
}

run_labeled() {
  local label="$1"
  local rate="$2"
  DURATION="$DURATION" RATE="$rate" SEED="$SEED" PAYER=zipf ZIPF_S="$ZIPF_S" \
    LABEL="$label" "$ROOT/bench/run.sh"
}

human_rate() {
  local r=$1
  if (( r >= 1000 && r % 1000 == 0 )); then echo "$((r / 1000))k"; else echo "$r"; fi
}

analyze_json() {
  python3 - "$1" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    r = json.load(f)
m, c = r["metrics"], r["config"]
rate = c["rate_per_sec"]
ok = m["ok"]
completed = m["completed"]
thr_ok = m["throughput_ok_per_sec"]
rej = m.get("rejections_by_reason") or {}
rpc = rej.get("rpc_error", 0)
if ok > 0 and thr_ok > 0:
    elapsed = ok / thr_ok
else:
    elapsed = c["duration_sec"]
completion_thr = completed / elapsed if elapsed > 0 else 0
ratio = completion_thr / rate if rate else 0
ok_ratio = thr_ok / rate if rate else 0
print(f"{completion_thr:.2f}|{thr_ok:.2f}|{rate}|{ratio:.4f}|{ok_ratio:.4f}|{elapsed:.2f}|{m['p99_micros']}|{rej}|{r['checker']['pass']}")
PY
}

build_once
LAST_GOOD=""
FOUND_CEILING=""

for rate in "${RATES[@]}"; do
  label="day1 sweep $(human_rate "$rate")"
  echo "========== ceiling probe: $label ($rate/s) =========="
  if ! run_labeled "$label" "$rate"; then
    echo "CHECKER FAILED at $rate/s"
    FOUND_CEILING="$rate"
    break
  fi
  latest=$(ls -t "$ROOT/bench/results/"*.json | head -1)
  IFS='|' read -r comp_thr ok_thr sched cratio okratio elapsed p99 rejs pass <<< "$(analyze_json "$latest")"
  echo "  completion_throughput=${comp_thr}/s ok_throughput=${ok_thr}/s elapsed=${elapsed}s"
  echo "  completion_ratio=${cratio} ok_ratio=${okratio} (need completion_ratio >= ${CEILING_RATIO}) p99=${p99}us rejs=${rejs}"
  if python3 - "$cratio" "$CEILING_RATIO" <<'PY'
import sys
sys.exit(0 if float(sys.argv[1]) >= float(sys.argv[2]) else 1)
PY
  then
    LAST_GOOD="$rate"
    echo "  still within ${CEILING_RATIO} of scheduled rate (by completions)"
  else
  echo "  CEILING: completion throughput fell below ${CEILING_RATIO} of scheduled at ${rate}/s"
    FOUND_CEILING="$rate"
    break
  fi
done

echo ""
echo "Summary:"
if [[ -n "$LAST_GOOD" ]]; then
  echo "  Last rate meeting ${CEILING_RATIO} completion ratio: ${LAST_GOOD}/s"
fi
if [[ -n "$FOUND_CEILING" ]]; then
  echo "  First rate below threshold: ${FOUND_CEILING}/s"
else
  echo "  No saturation in RATES list; increase RATES in find_ceiling.sh"
fi