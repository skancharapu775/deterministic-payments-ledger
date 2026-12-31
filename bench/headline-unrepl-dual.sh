#!/usr/bin/env bash
# Unreplicated Calvin with two load generators. Combined success, max drain,
# and max p99 of the two generators decide sustain.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"

if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
  echo "unrepl-dual: not on AC Power" >&2
  exit 1
fi
if ioreg -r -k AppleClamshellState -d 4 2>/dev/null | grep -q '"AppleClamshellState" = Yes'; then
  echo "unrepl-dual: lid is closed" >&2
  exit 1
fi

RATE="${RATE:?}"
SEED="${SEED:?}"
PAYER="${PAYER:?}"
DURATION="${DURATION:-15s}"
MAX_DRAIN="${MAX_DRAIN:-20s}"
LAT="${FSYNC_SIM_LATENCY:-1ms}"
ESCROW="${ESCROW:-on}"
LABEL="${LABEL:?}"
RESULTS_DIR="${RESULTS_DIR:?}"
SEED_A="${SEED_A:-$SEED}"
SEED_B="${SEED_B:-$((SEED + 1))}"
if [[ "$SEED_A" == "$SEED_B" ]]; then
  echo "unrepl-dual: generator seeds must differ" >&2
  exit 1
fi
mkdir -p "$RESULTS_DIR"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
EPOCH_LOG="$RESULTS_DIR/${TS}.epochs.log"
LOG_DIR="$RESULTS_DIR/${TS}.logs"
mkdir -p "$LOG_DIR"
SUMMARY="$RESULTS_DIR/points.jsonl"
touch "$SUMMARY"

go build -o "$ROOT/bin/shard" ./cmd/shard
go build -o "$ROOT/bin/loadgen" ./cmd/loadgen
go build -o "$ROOT/bin/sequencer" ./cmd/sequencer
go build -o "$ROOT/bin/check" ./cmd/check
go build -o "$ROOT/bin/wait-shards" ./cmd/wait-shards
go build -o "$ROOT/bin/hotbalances" ./cmd/hotbalances

SHARDS=4
ACCOUNTS=1000
SPLIT=$((RATE / 2))
ADDRS=()
PIDS=()
cleanup() {
  local pid
  for pid in "${PIDS[@]+"${PIDS[@]}"}"; do
    kill "$pid" 2>/dev/null || true
  done
  sleep 0.2
  for pid in "${PIDS[@]+"${PIDS[@]}"}"; do
    kill -9 "$pid" 2>/dev/null || true
  done
  pkill -9 -f "$ROOT/bin/shard" 2>/dev/null || true
  pkill -9 -f "$ROOT/bin/sequencer" 2>/dev/null || true
  pkill -9 -f "$ROOT/bin/loadgen" 2>/dev/null || true
}
trap cleanup EXIT

pkill -9 -f "$ROOT/bin/shard" 2>/dev/null || true
pkill -9 -f "$ROOT/bin/sequencer" 2>/dev/null || true
pkill -9 -f "$ROOT/bin/loadgen" 2>/dev/null || true
sleep 0.3

HOT_BALANCES="$("$ROOT/bin/hotbalances" \
  -hot-accounts 10 -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
  -payer "$PAYER" -zipf-s 1.2 -hot-placement hashed -seed "$SEED" \
  -rate "$RATE" -duration "$DURATION")"
echo "hot balances (10 accounts, placement=hashed, seed=$SEED): $HOT_BALANCES"

for ((i = 0; i < SHARDS; i++)); do
  ADDRS+=("127.0.0.1:$((50051 + i))")
done
ADDRS_CSV=$(IFS=,; echo "${ADDRS[*]}")

rebalance=()
if [[ "$ESCROW" == "on" ]]; then
  rebalance=(-rebalance-threshold 0.25)
fi

for ((i = 0; i < SHARDS; i++)); do
  "$ROOT/bin/shard" \
    -shard-id "$i" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
    -starting-balance 10000000 -addr "${ADDRS[$i]}" \
    -mode sequencer -inject-delay 500us -fsync sim -fsync-sim-latency "$LAT" \
    -shard-addrs "$ADDRS_CSV" -dedupe-epochs 20000 -dedupe-window 20s -wait-mode account \
    -shard-replicas 1 -replica-id 0 -sequencer-addrs 127.0.0.1:50081 \
    -hot-balances "$HOT_BALANCES" -hot-placement hashed -seed "$SEED" \
    "${rebalance[@]+"${rebalance[@]}"}" \
    >"$LOG_DIR/shard-${i}.log" 2>&1 &
  PIDS+=("$!")
done

if ! "$ROOT/bin/wait-shards" -addrs "$ADDRS_CSV" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" -timeout 45s; then
  echo "unrepl-dual: shards failed" >&2
  exit 1
fi

"$ROOT/bin/sequencer" \
  -addr 127.0.0.1:50081 \
  -shard-addrs "$ADDRS_CSV" -num-shards "$SHARDS" -shard-replicas 1 \
  -epoch-ms 5 -epoch-max 4096 -log "$EPOCH_LOG" \
  -inject-delay 500us -escrow "$ESCROW" -hot-accounts 10 \
  -accounts-per-shard "$ACCOUNTS" -hot-placement hashed -seed "$SEED" \
  -fsync sim -fsync-sim-latency "$LAT" \
  >"$LOG_DIR/sequencer.log" 2>&1 &
PIDS+=("$!")

for i in $(seq 1 50); do
  if nc -z 127.0.0.1 50081 2>/dev/null; then
    break
  fi
  sleep 0.1
done

echo "=== $LABEL @ ${RATE}/s (${SPLIT}+${SPLIT}) generators=${SEED_A}+${SEED_B} ==="
"$ROOT/bin/loadgen" \
  -addrs "$ADDRS_CSV" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
  -starting-balance 10000000 -rate "$SPLIT" -duration "$DURATION" -seed "$SEED_A" \
  -payer "$PAYER" -zipf-s 1.2 -hot-placement hashed \
  -label "${LABEL} a" -results-dir "$RESULTS_DIR" -timestamp "${TS}a" \
  -mode sequencer -cross-shard-pct 50 -inject-delay 500us -epoch-ms 5 \
  -fsync sim -fsync-sim-latency "$LAT" -wait-mode account -max-drain "$MAX_DRAIN" \
  -retry-window 0s -dedupe-window 20s -escrow "$ESCROW" -hot-accounts 10 -hot-balances "$HOT_BALANCES" \
  -sequencer 127.0.0.1:50081 &
lg_a=$!
"$ROOT/bin/loadgen" \
  -addrs "$ADDRS_CSV" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS" \
  -starting-balance 10000000 -rate "$SPLIT" -duration "$DURATION" -seed "$SEED_B" \
  -payer "$PAYER" -zipf-s 1.2 -hot-placement hashed \
  -label "${LABEL} b" -results-dir "$RESULTS_DIR" -timestamp "${TS}b" \
  -mode sequencer -cross-shard-pct 50 -inject-delay 500us -epoch-ms 5 \
  -fsync sim -fsync-sim-latency "$LAT" -wait-mode account -max-drain "$MAX_DRAIN" \
  -retry-window 0s -dedupe-window 20s -escrow "$ESCROW" -hot-accounts 10 -hot-balances "$HOT_BALANCES" \
  -sequencer 127.0.0.1:50081 &
lg_b=$!
wait "$lg_a"
wait "$lg_b"

kill "${PIDS[${#PIDS[@]}-1]}" 2>/dev/null || true
sleep 0.3

CHECK_JSON="$RESULTS_DIR/${TS}.checker.json"
CHECK_ARGS=(
  -addrs "$ADDRS_CSV" -num-shards "$SHARDS" -accounts-per-shard "$ACCOUNTS"
  -starting-balance 10000000 -mode sequencer -json-out "$CHECK_JSON"
  -epoch-log "$EPOCH_LOG" -dedupe-epochs 20000 -dedupe-window 20s -shard-replicas 1
  -hot-balances "$HOT_BALANCES" -hot-placement hashed -seed "$SEED"
)
ok=0
for i in $(seq 1 60); do
  if "$ROOT/bin/check" "${CHECK_ARGS[@]}" >"$LOG_DIR/check.out" 2>&1; then
    ok=1
    break
  fi
  sleep 0.2
done
cat "$LOG_DIR/check.out" || true
if [[ "$ok" -ne 1 ]]; then
  echo "unrepl-dual: checker failed" >&2
  exit 1
fi

python3 - "$LABEL" "$RATE" "$SEED" "$SEED_A" "$SEED_B" \
  "$RESULTS_DIR/${TS}a.json" "$RESULTS_DIR/${TS}b.json" "$CHECK_JSON" "$SUMMARY" <<'PY'
import json, sys
label, rate, seed, seed_a, seed_b, ja, jb, check_path, summary = sys.argv[1:10]
a = json.load(open(ja))
b = json.load(open(jb))
chk = json.load(open(check_path))
def part(r):
    m = r["metrics"]
    return {
        "ok": m.get("ok"),
        "scheduled": m.get("scheduled"),
        "drain_seconds": m.get("drain_seconds"),
        "p99_micros": m.get("ok_p99_micros") or m.get("p99_micros"),
        "success_rate": m.get("success_rate"),
        "status": m.get("status"),
        "dirty": (r.get("git") or {}).get("dirty"),
        "commit": (r.get("git") or {}).get("commit"),
    }
pa, pb = part(a), part(b)
okn = (pa["ok"] or 0) + (pb["ok"] or 0)
sched = (pa["scheduled"] or 0) + (pb["scheduled"] or 0)
drain = max(float(pa["drain_seconds"] or 0), float(pb["drain_seconds"] or 0))
p99 = max(int(pa["p99_micros"] or 0), int(pb["p99_micros"] or 0))
succ = okn / sched if sched else 0
status_ok = pa["status"] == "drained" and pb["status"] == "drained"
out = {
    "label": label,
    "rate": int(rate),
    "seed": int(seed),
    "loadgen_seeds": [int(seed_a), int(seed_b)],
    "scheduled": sched,
    "ok": okn,
    "success_rate": succ,
    "drain_seconds": drain,
    "p99_micros": p99,
    "status": "drained" if status_ok else f"{pa['status']}/{pb['status']}",
    "checker": chk.get("pass"),
    "dirty": pa["dirty"] or pb["dirty"],
    "commit": pa["commit"],
    "file_a": ja,
    "file_b": jb,
}
with open(summary, "a") as f:
    f.write(json.dumps(out) + "\n")
print(json.dumps(out, indent=2))
sustained = status_ok and drain < 1 and p99 < 100000 and succ >= 0.99 and chk.get("pass")
sys.exit(0 if sustained else 2)
PY
