#!/usr/bin/env bash
# Diagnose saturation at ~180k scheduled tps: CPU samples + shard-0 pprof.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=common.sh
source "$ROOT/bench/common.sh"

SHARDS=4
BASE_PORT=50051
DURATION="${DURATION:-15s}"
RATE="${RATE:-180000}"
SPLIT_RATE="${SPLIT_RATE:-90000}"
RESULTS_DIR="$ROOT/bench/results"
OUT_DIR="$RESULTS_DIR/saturation-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$OUT_DIR"

go build -o "$ROOT/bin/shard" ./cmd/shard
go build -o "$ROOT/bin/loadgen" ./cmd/loadgen
go build -o "$ROOT/bin/wait-shards" ./cmd/wait-shards

SHARD_0_EXTRA_ARGS=( -pprof 127.0.0.1:6070 )
trap bench_cleanup EXIT

stop_cpu_sample() {
  [[ -n "${CPU_PID:-}" ]] && kill "$CPU_PID" 2>/dev/null || true
  wait "$CPU_PID" 2>/dev/null || true
  CPU_PID=""
}

wait_sched_done() {
  local lg_pid=$1
  local cpu_file=$2
  local d="${DURATION%s}"
  local secs=$(( ${d%.*} + 3 ))
  sleep "$secs"
  stop_cpu_sample
  echo "(cpu sampling stopped after ~${secs}s; loadgen pid=$lg_pid still draining)" >>"${cpu_file%.txt}.note"
}

start_cpu_sample() {
  local file="$1"
  : >"$file"
  (
    while true; do
      echo "# ts=$(date +%s.%N)"
      ps ax -o pid=,%cpu=,command= 2>/dev/null | grep "$ROOT/bin/" | grep -E '/(shard|loadgen)' || true
      sleep 0.25
    done
  ) >>"$file" &
  CPU_PID=$!
}

summarize_cpu() {
  python3 - "$1" "$2" <<'PY'
import re, sys
from collections import defaultdict
path, out = sys.argv[1], sys.argv[2]
max_cpu = defaultdict(float)
with open(path) as f:
    for line in f:
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        m = re.match(r'\s*(\d+)\s+(\d+(?:\.\d+)?)\s+(.*)$', line)
        if not m:
            continue
        pid, cpu, cmd = int(m.group(1)), float(m.group(2)), m.group(3)
        if '/shard' in cmd:
            k = 'shard'
        elif '/loadgen' in cmd:
            k = 'loadgen'
        else:
            continue
        max_cpu[(k, pid)] = max(max_cpu[(k, pid)], cpu)
lines = []
for (k, pid), cpu in sorted(max_cpu.items(), key=lambda x: -x[1]):
    lines.append(f"{k} pid={pid} max_cpu%={cpu:.1f}")
with open(out, 'w') as f:
    f.write('\n'.join(lines) + '\n')
print(open(out).read(), end='')
PY
}

run_load() {
  local mode="$1"
  bench_start_shards "$OUT_DIR"
  local addrs="$BENCH_ADDRS_CSV"
  local cpu_file="$OUT_DIR/cpu-${mode}.txt"
  local log="$OUT_DIR/load-${mode}.log"
  start_cpu_sample "$cpu_file"

  if [[ "$mode" == "single" ]]; then
    echo "=== single loadgen @ ${RATE}/s for ${DURATION} ===" | tee "$log"
    (
      sleep 2
      capture_pprof 12
    ) &
    PPROF_PID=$!
    "$ROOT/bin/loadgen" -addrs "$addrs" -num-shards "$SHARDS" \
      -rate "$RATE" -duration "$DURATION" -seed 1 -payer zipf -zipf-s 1.2 \
      -label "saturation single ${RATE}" 2>&1 | tee -a "$log" &
    BENCH_LOADGEN_PIDS+=("$!")
    LG_SINGLE=$!
    wait_sched_done "$LG_SINGLE" "$cpu_file"
    wait "$LG_SINGLE" || true
    wait "$PPROF_PID" 2>/dev/null || true
    BENCH_LOADGEN_PIDS=()
  else
    echo "=== dual loadgen @ ${SPLIT_RATE}/s each for ${DURATION} ===" | tee "$log"
    "$ROOT/bin/loadgen" -addrs "$addrs" -num-shards "$SHARDS" \
      -rate "$SPLIT_RATE" -duration "$DURATION" -seed 1 -payer zipf -zipf-s 1.2 \
      -label "saturation dual-a" 2>&1 | tee -a "$log" &
    BENCH_LOADGEN_PIDS+=("$!")
    LG_A=$!
    "$ROOT/bin/loadgen" -addrs "$addrs" -num-shards "$SHARDS" \
      -rate "$SPLIT_RATE" -duration "$DURATION" -seed 2 -payer zipf -zipf-s 1.2 \
      -label "saturation dual-b" 2>&1 | tee -a "$log" &
    BENCH_LOADGEN_PIDS+=("$!")
    LG_B=$!
    wait_sched_done "$LG_A" "$cpu_file"
    wait "$LG_A" "$LG_B" || true
    BENCH_LOADGEN_PIDS=()
  fi
  echo "--- CPU summary ($mode) ---" | tee -a "$log"
  summarize_cpu "$cpu_file" "$OUT_DIR/cpu-${mode}-summary.txt" | tee -a "$log"
}

capture_pprof() {
  curl -sf "http://127.0.0.1:6070/debug/pprof/profile?seconds=${1:-12}" \
    -o "$OUT_DIR/shard0-cpu.pprof" || echo "pprof capture failed"
}

echo "Output directory: $OUT_DIR"

run_load single

if [[ -f "$OUT_DIR/shard0-cpu.pprof" ]]; then
  go tool pprof -top -nodecount=25 "$OUT_DIR/shard0-cpu.pprof" >"$OUT_DIR/shard0-pprof-top.txt" 2>&1 || true
fi

run_load dual
echo "Done. Artifacts in $OUT_DIR"