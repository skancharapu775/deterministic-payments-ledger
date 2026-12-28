#!/usr/bin/env bash
# Dual loadgens split offered rate to probe Calvin wait-account above ~40k/s.
# Idempotency keys use distinct RNG seeds. Default pair is seeds 1 and 2 with
# hot balances from seed 1, matching dual-loadgen-20261226T045955Z.
# Override with SEED (hashed placement / hot balances) and SEEDS (two loadgens).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=common.sh
source "$ROOT/bench/common.sh"

if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
  echo "dual-loadgen: pmset does not report AC Power" >&2
  exit 1
fi
if ioreg -r -k AppleClamshellState -d 4 2>/dev/null | grep -q '"AppleClamshellState" = Yes'; then
  echo "dual-loadgen: lid is closed (AppleClamshellState = Yes)" >&2
  exit 1
fi

SHARDS="${SHARDS:-4}"
BASE_PORT="${BASE_PORT:-50051}"
ACCOUNTS="${ACCOUNTS_PER_SHARD:-1000}"
BALANCE="${STARTING_BALANCE:-10000000}"
DURATION="${DURATION:-15s}"
MAX_DRAIN="${MAX_DRAIN:-20s}"
SEED="${SEED:-1}"
# Two generators must not share an idempotency-key prefix (`<seed>-<n>`).
if [[ -n "${SEEDS:-}" ]]; then
  # shellcheck disable=SC2206
  SEEDS_ARR=($SEEDS)
else
  SEEDS_ARR=("$SEED" "$((SEED + 1))")
fi
if [[ ${#SEEDS_ARR[@]} -ne 2 ]]; then
  echo "dual-loadgen: SEEDS must name exactly two generator seeds" >&2
  exit 1
fi
if [[ "${SEEDS_ARR[0]}" == "${SEEDS_ARR[1]}" ]]; then
  echo "dual-loadgen: generator seeds must differ so idempotency keys cannot collide" >&2
  exit 1
fi
SEED_A="${SEEDS_ARR[0]}"
SEED_B="${SEEDS_ARR[1]}"
OUT="${OUT:-$ROOT/bench/results/dual-loadgen-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

export BENCH_CAFFEINATED=1
if [[ -z "${BENCH_CAFFEINATED_ACTIVE:-}" ]]; then
  export BENCH_CAFFEINATED_ACTIVE=1
  exec caffeinate -dims "$0" "$@"
fi

go build -o "$ROOT/bin/shard" ./cmd/shard
go build -o "$ROOT/bin/loadgen" ./cmd/loadgen
go build -o "$ROOT/bin/sequencer" ./cmd/sequencer
go build -o "$ROOT/bin/hotbalances" ./cmd/hotbalances
go build -o "$ROOT/bin/leaderaddr" ./cmd/leaderaddr

bench_seconds() {
  local v="$1"
  case "$v" in
    *ms) echo $(( (${v%ms} + 999) / 1000 )) ;;
    *s) echo "${v%s}" ;;
    *m) echo $(( ${v%m} * 60 )) ;;
    *) echo "$v" ;;
  esac
}

RUN_CAP_SEC=$(( $(bench_seconds "$DURATION") + $(bench_seconds "$MAX_DRAIN") + 120 ))

stop_cpu_sample() {
  [[ -n "${CPU_PID:-}" ]] && kill "$CPU_PID" 2>/dev/null || true
  wait "$CPU_PID" 2>/dev/null || true
  CPU_PID=""
}

start_cpu_sample() {
  local file="$1"
  : >"$file"
  (
    while true; do
      echo "# ts=$(date +%s.%N)"
      ps ax -o pid=,%cpu=,command= 2>/dev/null | grep "$ROOT/bin/" \
        | grep -E '/(shard|loadgen|sequencer)' || true
      sleep 0.25
    done
  ) >>"$file" &
  CPU_PID=$!
}

summarize_cpu() {
  python3 - "$1" "$2" <<'PY'
import re, sys
from collections import defaultdict
path, out = sys.argv[1:3]
max_cpu = defaultdict(float)
with open(path) as f:
    for line in f:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        m = re.match(r"\s*(\d+)\s+(\d+(?:\.\d+)?)\s+(.*)$", line)
        if not m:
            continue
        pid, cpu, cmd = int(m.group(1)), float(m.group(2)), m.group(3)
        if "/loadgen" in cmd:
            max_cpu[("loadgen", pid)] = max(max_cpu[("loadgen", pid)], cpu)
        elif "/sequencer" in cmd:
            max_cpu[("sequencer", pid)] = max(max_cpu[("sequencer", pid)], cpu)
        elif "/shard" in cmd:
            max_cpu[("shard", pid)] = max(max_cpu[("shard", pid)], cpu)
lines = []
load = sorted((cpu for (k, _), cpu in max_cpu.items() if k == "loadgen"), reverse=True)
seq = sorted((cpu for (k, _), cpu in max_cpu.items() if k == "sequencer"), reverse=True)
for i, cpu in enumerate(load):
    lines.append(f"loadgen{i} max_cpu%={cpu:.1f}")
if seq:
    lines.append(f"sequencer max_cpu%={seq[0]:.1f}")
with open(out, "w") as f:
    f.write("\n".join(lines) + "\n")
print(open(out).read(), end="")
PY
}

run_dual() {
  local label="$1" rate="$2" escrow="$3"
  local split=$(( rate / 2 ))
  trap bench_cleanup EXIT
  local log_dir="$OUT/logs-${label// /_}"
  mkdir -p "$log_dir"
  export MODE=sequencer FSYNC=sim FSYNC_SIM_LATENCY=1ms INJECT_DELAY=500us \
    RETRY_WINDOW=0s WAIT_MODE=account ESCROW="$escrow" HOT_ACCOUNTS=10 \
    HOT_PLACEMENT=hashed SEED="$SEED" ZIPF_S=1.2 CROSS_SHARD_PCT=50
  HOT_BALANCES="$("$ROOT/bin/hotbalances" \
    -hot-accounts 10 -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
    -payer zipf -zipf-s 1.2 -hot-placement hashed -seed "$SEED" \
    -rate "$rate" -duration "$DURATION")"
  export HOT_BALANCES

  bench_start_shards "$log_dir"
  local epoch_log="$OUT/${label// /_}.epochs.log"
  bench_start_sequencer "$log_dir" "$epoch_log"
  local seq_pid="${BENCH_EXTRA_PIDS[0]:-}"

  local cpu_file="$OUT/cpu-${label// /_}.txt"
  start_cpu_sample "$cpu_file"
  local ts
  ts="$(date -u +%Y%m%dT%H%M%SZ)"
  echo "=== $label @ ${rate}/s (${split}+${split}) escrow=$escrow seed=$SEED generators=${SEED_A}+${SEED_B} ==="

  "$ROOT/bin/loadgen" \
    -addrs "$BENCH_ADDRS_CSV" -num-shards "$SHARDS" \
    -accounts-per-shard "$ACCOUNTS" -starting-balance "$BALANCE" \
    -rate "$split" -duration "$DURATION" -seed "$SEED_A" -payer zipf -zipf-s 1.2 \
    -hot-placement hashed -mode sequencer -cross-shard-pct 50 -inject-delay 500us \
    -fsync sim -fsync-sim-latency 1ms -wait-mode account -max-drain "$MAX_DRAIN" \
    -retry-window 0s -escrow "$escrow" -hot-accounts 10 -hot-balances "$HOT_BALANCES" \
    -sequencer "$BENCH_SEQUENCER_ADDR" -label "${label} a" \
    -results-dir "$OUT" -timestamp "${ts}a" &
  local lg_a=$!
  BENCH_LOADGEN_PIDS+=("$lg_a")

  "$ROOT/bin/loadgen" \
    -addrs "$BENCH_ADDRS_CSV" -num-shards "$SHARDS" \
    -accounts-per-shard "$ACCOUNTS" -starting-balance "$BALANCE" \
    -rate "$split" -duration "$DURATION" -seed "$SEED_B" -payer zipf -zipf-s 1.2 \
    -hot-placement hashed -mode sequencer -cross-shard-pct 50 -inject-delay 500us \
    -fsync sim -fsync-sim-latency 1ms -wait-mode account -max-drain "$MAX_DRAIN" \
    -retry-window 0s -escrow "$escrow" -hot-accounts 10 -hot-balances "$HOT_BALANCES" \
    -sequencer "$BENCH_SEQUENCER_ADDR" -label "${label} b" \
    -results-dir "$OUT" -timestamp "${ts}b" &
  local lg_b=$!
  BENCH_LOADGEN_PIDS+=("$lg_b")

  local deadline=$((SECONDS + RUN_CAP_SEC))
  while kill -0 "$lg_a" 2>/dev/null || kill -0 "$lg_b" 2>/dev/null; do
    if (( SECONDS >= deadline )); then
      kill -TERM "$lg_a" "$lg_b" 2>/dev/null || true
      sleep 1
      kill -KILL "$lg_a" "$lg_b" 2>/dev/null || true
      break
    fi
    if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
      kill -TERM "$lg_a" "$lg_b" 2>/dev/null || true
      break
    fi
    sleep 0.2
  done
  wait "$lg_a" 2>/dev/null || true
  wait "$lg_b" 2>/dev/null || true
  BENCH_LOADGEN_PIDS=()
  sleep 0.5
  stop_cpu_sample

  local seq_cpu=""
  if [[ -n "$seq_pid" ]]; then
    seq_cpu="$(bench_cpu_seconds "$seq_pid")"
  fi
  bench_stop_extras
  summarize_cpu "$cpu_file" "$OUT/cpu-${label// /_}-summary.txt"

  python3 - "$label" "$rate" "$escrow" "$OUT/${ts}a.json" "$OUT/${ts}b.json" \
    "$OUT/cpu-${label// /_}-summary.txt" "$seq_cpu" "$SUMMARY" \
    "$SEED" "$SEED_A" "$SEED_B" <<'PY'
import json, sys
label, rate, escrow, ja, jb, cpu_summary, seq_cpu, summary, seed, seed_a, seed_b = sys.argv[1:12]
rows = []
for p in (ja, jb):
    try:
        rows.append(json.load(open(p)))
    except FileNotFoundError:
        rows.append(None)
def part(r):
    if not r:
        return {}
    m = r["metrics"]
    return {
        "label": r.get("label"),
        "ok": m.get("ok"),
        "scheduled": m.get("scheduled"),
        "throughput_ok_per_sec": m.get("throughput_ok_per_sec"),
        "drain_seconds": m.get("drain_seconds"),
        "p99_micros": m.get("p99_micros"),
        "success_rate": m.get("success_rate"),
        "status": m.get("status"),
        "cpu_seconds": m.get("cpu_seconds"),
    }
a, b = part(rows[0]), part(rows[1])
ok = (a.get("ok") or 0) + (b.get("ok") or 0)
sched = (a.get("scheduled") or 0) + (b.get("scheduled") or 0)
drain = max(float(a.get("drain_seconds") or 0), float(b.get("drain_seconds") or 0))
dur = 15.0
wall = dur + drain
p99 = max(int(a.get("p99_micros") or 0), int(b.get("p99_micros") or 0))
succ = ok / sched if sched else 0
cpu_txt = open(cpu_summary).read() if cpu_summary else ""
out = {
    "label": label,
    "rate_offered": int(rate),
    "escrow": escrow,
    "hot_balance_seed": int(seed),
    "loadgen_seeds": [int(seed_a), int(seed_b)],
    "loadgen_a": a,
    "loadgen_b": b,
    "combined_ok": ok,
    "combined_scheduled": sched,
    "wall_ok_per_sec": ok / wall if wall else None,
    "max_drain_seconds": drain,
    "max_p99_micros": p99,
    "combined_success_rate": succ,
    "cpu_sample_summary": cpu_txt.strip(),
    "sequencer_cpu_seconds": float(seq_cpu) if seq_cpu else None,
}
with open(summary, "a") as f:
    f.write(json.dumps(out) + "\n")
print(json.dumps(out, indent=2))
PY
  trap - EXIT
  bench_cleanup
}

RATES_ARR=(${RATES:-50000 60000 80000})
ESCROWS_ARR=(${ESCROWS:-off on})
for rate in "${RATES_ARR[@]}"; do
  for esc in "${ESCROWS_ARR[@]}"; do
    run_dual "dual-loadgen calvin wait-account escrow-${esc} zipf cross50 fsync-sim-1ms seed${SEED}" \
      "$rate" "$esc"
  done
done

echo "DUAL LOADGEN DONE out=$OUT"