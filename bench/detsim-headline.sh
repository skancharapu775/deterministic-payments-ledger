#!/usr/bin/env bash
# Stage verification: both 1ms headline cells, seeds 1-3, single pass.
# Calvin zipf 92k / uniform 78k; 2PC zipf 18k / uniform 26k.
# A seed that currently passes and now fails is a regression.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"
export GODEBUG=gctrace=1

STAGE="${STAGE:-stage0}"
OUT="${OUT:-$ROOT/bench/results/detsim-${STAGE}-headline-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

restore_index() {
  git checkout -- bench/results/index.csv
}

newest_result() {
  ls -t "$1"/*.json | grep -v checker | grep -v stats | grep -v validity | head -1
}

sustained() {
  python3 - "$1" <<'PY'
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
status = m.get("status") or ""
drain = float(m.get("drain_seconds") or 0)
p99 = int(m.get("ok_p99_micros") or m.get("p99_micros") or 0)
success = float(m.get("success_rate") or 0)
ok = status == "drained" and drain < 1 and p99 < 100_000 and success >= 0.99
sys.exit(0 if ok else 1)
PY
}

append_point() {
  python3 - "$1" "$2" <<'PY' >>"$SUMMARY"
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
chk = rec.get("checker") or {}
inv = {i.get("id"): i.get("pass") for i in chk.get("invariants") or []}
print(json.dumps({
    "label": rec.get("label"),
    "payer": (rec.get("config") or {}).get("payer_mode"),
    "rate": (rec.get("config") or {}).get("rate_per_sec"),
    "seed": (rec.get("config") or {}).get("seed"),
    "status": m.get("status"),
    "ok_p99_micros": m.get("ok_p99_micros"),
    "success_rate": m.get("success_rate"),
    "drain_seconds": m.get("drain_seconds"),
    "checker": chk.get("pass"),
    "atomic": inv.get("ATOMIC"),
    "dirty": (rec.get("git") or {}).get("dirty"),
    "commit": (rec.get("git") or {}).get("commit"),
    "rc": int(sys.argv[2]),
    "file": sys.argv[1],
}))
PY
}

run_calvin() {
  local payer="$1" rate="$2" seed="$3"
  local label="detsim ${STAGE} calvin 1ms ${payer} ${rate} s${seed}"
  echo "=== settle before $label ==="
  "$ROOT/bench/headline-settle.sh"
  restore_index
  if [[ -n "$(git status --porcelain)" ]]; then
    echo "tree dirty before $label" >&2
    git status --porcelain >&2
    exit 1
  fi
  echo "=== $label ==="
  dest="$OUT/calvin-${payer}-${rate}-s${seed}"
  mkdir -p "$dest"
  python3 "$ROOT/bench/detsim-cpu-sample.py" "$dest/cpu-sample.txt" &
  sampler=$!
  set +e
  RATE="$rate" SEED="$seed" PAYER="$payer" FSYNC_SIM_LATENCY=1ms ESCROW=on \
    DURATION=15s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$dest" \
    ./bench/headline-unrepl-run.sh >"$dest/harness.log" 2>&1
  rc=$?
  set -e
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  restore_index
  cat "$dest/harness.log"
  newest="$(newest_result "$dest")"
  python3 "$ROOT/bench/detsim-validity.py" \
    "$dest/cpu-sample.txt" "$newest" "$dest/validity.json" || true
  append_point "$newest" "$rc"
  if (( rc != 0 )) || ! sustained "$newest"; then
    echo "REGRESSION $label rc=$rc result=$newest" >&2
    exit 1
  fi
}

run_twopc() {
  local payer="$1" rate="$2" seed="$3"
  local label="detsim ${STAGE} 2pc 1ms ${payer} ${rate} s${seed}"
  echo "=== settle before $label ==="
  "$ROOT/bench/headline-settle.sh"
  restore_index
  if [[ -n "$(git status --porcelain)" ]]; then
    echo "tree dirty before $label" >&2
    git status --porcelain >&2
    exit 1
  fi
  echo "=== $label ==="
  dest="$OUT/2pc-${payer}-${rate}-s${seed}"
  mkdir -p "$dest"
  python3 "$ROOT/bench/detsim-cpu-sample.py" "$dest/cpu-sample.txt" &
  sampler=$!
  set +e
  MODE=2pc PAYER="$payer" ZIPF_S=1.2 RATE="$rate" SEED="$seed" DURATION=15s \
    CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
    TWOPC_PREPARE=parallel TWOPC_POLICY=wait-die TWOPC_ESCROW=on ESCROW=off \
    HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed RETRY_WINDOW=0s \
    WAIT_MODE=account WAIT_STATS=off MAX_DRAIN=20s COORDINATORS=2 \
    LABEL="$label" RESULTS_DIR="$dest" ./bench/run.sh >"$dest/harness.log" 2>&1
  rc=$?
  set -e
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  restore_index
  cat "$dest/harness.log"
  newest="$(newest_result "$dest")"
  python3 "$ROOT/bench/detsim-validity.py" \
    "$dest/cpu-sample.txt" "$newest" "$dest/validity.json" || true
  append_point "$newest" "$rc"
  if (( rc != 0 )) || ! sustained "$newest"; then
    echo "REGRESSION $label rc=$rc result=$newest" >&2
    exit 1
  fi
}

for seed in 1 2 3; do
  run_calvin zipf 92000 "$seed"
done
for seed in 1 2 3; do
  run_calvin uniform 78000 "$seed"
done
for seed in 1 2 3; do
  run_twopc zipf 18000 "$seed"
done
for seed in 1 2 3; do
  run_twopc uniform 26000 "$seed"
done

echo "HEADLINE DONE out=$OUT"
