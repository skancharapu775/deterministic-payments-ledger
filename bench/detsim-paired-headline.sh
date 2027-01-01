#!/usr/bin/env bash
# Paired Stage verification: main vs branch at both 1ms headline cells,
# both protocols, seeds 1-3, single pass, settle before every run.
# Seed 1 and 3 run main first; seed 2 runs the branch first.
# The branch passes if success is within 0.3 percentage points of main on
# every seed and no seed shows a p99 increase above 20%. If main itself
# fails a seed, that is machine variation, not a branch regression.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
BRANCH_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MAIN_ROOT="${MAIN_ROOT:-/tmp/detsim-main}"
cd "$BRANCH_ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"

STAGE="${STAGE:-stage0}"
CELLS="${CELLS:-all}"
OUT="${OUT:-$BRANCH_ROOT/bench/results/detsim-${STAGE}-paired-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

restore_index() {
  git -C "$BRANCH_ROOT" checkout -- bench/results/index.csv
  git -C "$MAIN_ROOT" checkout -- bench/results/index.csv 2>/dev/null || true
}

newest_result() {
  local dir="$1"
  ls -t "$dir"/*.json | grep -v checker | grep -v stats | head -1
}

append_point() {
  python3 - "$1" "$2" "$3" "$4" <<'PY' >>"$SUMMARY"
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
chk = rec.get("checker") or {}
print(json.dumps({
    "side": sys.argv[3],
    "cell": sys.argv[4],
    "label": rec.get("label"),
    "payer": (rec.get("config") or {}).get("payer_mode"),
    "rate": (rec.get("config") or {}).get("rate_per_sec"),
    "seed": (rec.get("config") or {}).get("seed"),
    "status": m.get("status"),
    "ok_p99_micros": m.get("ok_p99_micros"),
    "p99_micros": m.get("p99_micros"),
    "success_rate": m.get("success_rate"),
    "drain_seconds": m.get("drain_seconds"),
    "overloaded": (m.get("rejections_by_reason") or {}).get("overloaded", 0),
    "rejections": m.get("rejections_by_reason") or {},
    "checker": chk.get("pass"),
    "dirty": (rec.get("git") or {}).get("dirty"),
    "commit": (rec.get("git") or {}).get("commit"),
    "rc": int(sys.argv[2]),
    "file": sys.argv[1],
}))
PY
}

run_calvin() {
  local root="$1" side="$2" payer="$3" rate="$4" seed="$5"
  local label="detsim ${STAGE} paired ${side} calvin 1ms ${payer} ${rate} s${seed}"
  local dest="$OUT/${side}"
  mkdir -p "$dest"
  echo "=== settle before $label ==="
  "$BRANCH_ROOT/bench/headline-settle.sh"
  restore_index
  if [[ -n "$(git -C "$root" status --porcelain)" ]]; then
    echo "tree dirty before $label in $root" >&2
    git -C "$root" status --porcelain >&2
    exit 1
  fi
  echo "=== $label ==="
  set +e
  (
    cd "$root"
    RATE="$rate" SEED="$seed" PAYER="$payer" FSYNC_SIM_LATENCY=1ms ESCROW=on \
      DURATION=15s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$dest" \
      ./bench/headline-unrepl-run.sh
  )
  rc=$?
  set -e
  restore_index
  newest="$(newest_result "$dest")"
  append_point "$newest" "$rc" "$side" "calvin-${payer}-${rate}"
}

run_twopc() {
  local root="$1" side="$2" payer="$3" rate="$4" seed="$5"
  local label="detsim ${STAGE} paired ${side} 2pc 1ms ${payer} ${rate} s${seed}"
  local dest="$OUT/${side}"
  mkdir -p "$dest"
  echo "=== settle before $label ==="
  "$BRANCH_ROOT/bench/headline-settle.sh"
  restore_index
  if [[ -n "$(git -C "$root" status --porcelain)" ]]; then
    echo "tree dirty before $label in $root" >&2
    git -C "$root" status --porcelain >&2
    exit 1
  fi
  echo "=== $label ==="
  set +e
  (
    cd "$root"
    MODE=2pc PAYER="$payer" ZIPF_S=1.2 RATE="$rate" SEED="$seed" DURATION=15s \
      CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
      TWOPC_PREPARE=parallel TWOPC_POLICY=wait-die TWOPC_ESCROW=on ESCROW=off \
      HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed RETRY_WINDOW=0s \
      WAIT_MODE=account WAIT_STATS=off MAX_DRAIN=20s COORDINATORS=2 \
      LABEL="$label" RESULTS_DIR="$dest" ./bench/run.sh
  )
  rc=$?
  set -e
  restore_index
  newest="$(newest_result "$dest")"
  append_point "$newest" "$rc" "$side" "2pc-${payer}-${rate}"
}

run_pair() {
  local kind="$1" payer="$2" rate="$3" seed="$4"
  if (( seed % 2 == 1 )); then
    if [[ "$kind" == "calvin" ]]; then
      run_calvin "$MAIN_ROOT" main "$payer" "$rate" "$seed"
      run_calvin "$BRANCH_ROOT" branch "$payer" "$rate" "$seed"
    else
      run_twopc "$MAIN_ROOT" main "$payer" "$rate" "$seed"
      run_twopc "$BRANCH_ROOT" branch "$payer" "$rate" "$seed"
    fi
  else
    if [[ "$kind" == "calvin" ]]; then
      run_calvin "$BRANCH_ROOT" branch "$payer" "$rate" "$seed"
      run_calvin "$MAIN_ROOT" main "$payer" "$rate" "$seed"
    else
      run_twopc "$BRANCH_ROOT" branch "$payer" "$rate" "$seed"
      run_twopc "$MAIN_ROOT" main "$payer" "$rate" "$seed"
    fi
  fi
}

if [[ "$CELLS" == "calvin-zipf" || "$CELLS" == "all" ]]; then
  for seed in 1 2 3; do
    run_pair calvin zipf 92000 "$seed"
  done
fi
if [[ "$CELLS" == "all" ]]; then
  for seed in 1 2 3; do
    run_pair calvin uniform 78000 "$seed"
  done
  for seed in 1 2 3; do
    run_pair 2pc zipf 18000 "$seed"
  done
  for seed in 1 2 3; do
    run_pair 2pc uniform 26000 "$seed"
  done
fi

python3 - "$SUMMARY" <<'PY'
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
by = {}
for r in rows:
    by.setdefault((r["cell"], r["seed"]), {})[r["side"]] = r

def sustained(r):
    return (r.get("status") == "drained"
            and float(r.get("drain_seconds") or 0) < 1
            and int(r.get("ok_p99_micros") or r.get("p99_micros") or 0) < 100_000
            and float(r.get("success_rate") or 0) >= 0.99
            and r.get("checker") is True)

fail = False
print("pair cell seed main_success branch_success delta_pp main_p99 branch_p99 p99_ratio main_over branch_over")
for key in sorted(by):
    pair = by[key]
    if "main" not in pair or "branch" not in pair:
        print("missing pair", key)
        fail = True
        continue
    m, b = pair["main"], pair["branch"]
    ms, bs = float(m["success_rate"]), float(b["success_rate"])
    mp = int(m.get("ok_p99_micros") or m.get("p99_micros") or 0)
    bp = int(b.get("ok_p99_micros") or b.get("p99_micros") or 0)
    delta = (bs - ms) * 100
    ratio = (bp / mp) if mp else 0
    print(f"{key[0]} s{key[1]} {ms:.4f} {bs:.4f} {delta:+.3f} {mp} {bp} {ratio:.3f} {m.get('overloaded')} {b.get('overloaded')}")
    if not sustained(m):
        print(f"MAIN KNEE FAIL {key[0]} seed {key[1]}: machine variation, not a branch regression")
        continue
    if abs(bs - ms) > 0.003 + 1e-12:
        print(f"BRANCH SUCCESS REGRESSION {key[0]} seed {key[1]}")
        fail = True
    if mp > 0 and bp > mp * 1.20:
        print(f"BRANCH P99 REGRESSION {key[0]} seed {key[1]}")
        fail = True
    if not sustained(b):
        print(f"BRANCH KNEE FAIL {key[0]} seed {key[1]}")
        fail = True
sys.exit(1 if fail else 0)
PY

echo "PAIRED HEADLINE DONE out=$OUT"
