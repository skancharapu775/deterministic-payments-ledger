#!/usr/bin/env bash
# Paired Stage verification at about 90% of the 1ms knee.
# MODE=aa: main vs main, Calvin zipf 83k, seeds 1-3.
# MODE=paired: main vs branch, Calvin zipf 83k and uniform 70k,
# 2PC zipf 16k and uniform 23k, seeds 1-3.
# Seed 1 and 3 run the first side first; seed 2 reverses that order.
# Every run records processes above 10% CPU every 100 ms and sets
# GODEBUG=gctrace=1. A run is invalid if any process outside the cluster
# and load generators exceeds 30% CPU for more than 500 ms during load.
# Invalid runs stay in the results and are repeated once.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
BRANCH_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MAIN_ROOT="${MAIN_ROOT:-/tmp/detsim-main}"
cd "$BRANCH_ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"
export GODEBUG=gctrace=1

STAGE="${STAGE:-stage0}"
MODE="${MODE:-paired}"
CELLS="${CELLS:-all}"
OUT="${OUT:-$BRANCH_ROOT/bench/results/detsim-${STAGE}-${MODE}-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
INVALID_LOG="$OUT/invalid.jsonl"
touch "$SUMMARY" "$INVALID_LOG"
THRESHOLDS="${THRESHOLDS:-$BRANCH_ROOT/bench/detsim-calibrated-thresholds.json}"

restore_index() {
  git -C "$BRANCH_ROOT" checkout -- bench/results/index.csv
  git -C "$MAIN_ROOT" checkout -- bench/results/index.csv 2>/dev/null || true
}

newest_result() {
  local dir="$1"
  ls -t "$dir"/*.json | grep -v checker | grep -v stats | grep -v validity | grep -v invalid | head -1
}

append_point() {
  python3 - "$1" "$2" "$3" "$4" "$5" "$6" "$7" <<'PY' >>"$SUMMARY"
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
chk = rec.get("checker") or {}
valid = json.load(open(sys.argv[6]))
print(json.dumps({
    "side": sys.argv[3],
    "cell": sys.argv[4],
    "attempt": int(sys.argv[5]),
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
    "cpu": sys.argv[7],
    "valid": valid.get("valid"),
    "offenders": valid.get("offenders") or [],
}))
PY
}

run_once() {
  local root="$1" side="$2" kind="$3" payer="$4" rate="$5" seed="$6" attempt="$7"
  local cell="${kind}-${payer}-${rate}"
  local label="detsim ${STAGE} ${MODE} ${side} ${kind} 1ms ${payer} ${rate} s${seed} try${attempt}"
  local dest="$OUT/${cell}-s${seed}-${side}-try${attempt}"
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
  python3 "$BRANCH_ROOT/bench/detsim-cpu-sample.py" "$dest/cpu-sample.txt" &
  local sampler=$!
  set +e
  if [[ "$kind" == "calvin" ]]; then
    (
      cd "$root"
      RATE="$rate" SEED="$seed" PAYER="$payer" FSYNC_SIM_LATENCY=1ms ESCROW=on \
        DURATION=15s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$dest" \
        ./bench/headline-unrepl-run.sh
    ) >"$dest/harness.log" 2>&1
  else
    (
      cd "$root"
      MODE=2pc PAYER="$payer" ZIPF_S=1.2 RATE="$rate" SEED="$seed" DURATION=15s \
        CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
        TWOPC_PREPARE=parallel TWOPC_POLICY=wait-die TWOPC_ESCROW=on ESCROW=off \
        HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed RETRY_WINDOW=0s \
        WAIT_MODE=account WAIT_STATS=off MAX_DRAIN=20s COORDINATORS=2 \
        LABEL="$label" RESULTS_DIR="$dest" ./bench/run.sh
    ) >"$dest/harness.log" 2>&1
  fi
  rc=$?
  set -e
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  restore_index
  cat "$dest/harness.log"
  if (( rc != 0 )); then
    echo "run failed $label rc=$rc" >&2
    exit 1
  fi
  newest="$(newest_result "$dest")"
  set +e
  python3 "$BRANCH_ROOT/bench/detsim-validity.py" \
    "$dest/cpu-sample.txt" "$newest" "$dest/validity.json"
  local vrc=$?
  set -e
  append_point "$newest" "$rc" "$side" "$cell" "$attempt" "$dest/validity.json" "$dest/cpu-sample.txt"
  if (( vrc != 0 )); then
    python3 - "$dest/validity.json" "$side" "$cell" "$seed" "$attempt" "$dest" <<'PY' >>"$INVALID_LOG"
import json, sys
rep = json.load(open(sys.argv[1]))
print(json.dumps({
    "side": sys.argv[2],
    "cell": sys.argv[3],
    "seed": int(sys.argv[4]),
    "attempt": int(sys.argv[5]),
    "dir": sys.argv[6],
    "offenders": rep.get("offenders") or [],
}))
PY
    echo "INVALID $label"
    return 1
  fi
  echo "VALID $label"
  return 0
}

run_side() {
  local root="$1" side="$2" kind="$3" payer="$4" rate="$5" seed="$6"
  if run_once "$root" "$side" "$kind" "$payer" "$rate" "$seed" 1; then
    return 0
  fi
  echo "=== repeat once after invalid $side ${kind}-${payer}-${rate} s${seed} ==="
  run_once "$root" "$side" "$kind" "$payer" "$rate" "$seed" 2 || true
}

run_pair() {
  local kind="$1" payer="$2" rate="$3" seed="$4"
  local left_root left_side right_root right_side
  if [[ "$MODE" == "aa" ]]; then
    left_root="$MAIN_ROOT"; left_side="a"
    right_root="$MAIN_ROOT"; right_side="b"
  else
    left_root="$MAIN_ROOT"; left_side="main"
    right_root="$BRANCH_ROOT"; right_side="branch"
  fi
  if (( seed % 2 == 1 )); then
    run_side "$left_root" "$left_side" "$kind" "$payer" "$rate" "$seed"
    run_side "$right_root" "$right_side" "$kind" "$payer" "$rate" "$seed"
  else
    run_side "$right_root" "$right_side" "$kind" "$payer" "$rate" "$seed"
    run_side "$left_root" "$left_side" "$kind" "$payer" "$rate" "$seed"
  fi
}

if [[ "$MODE" == "aa" ]]; then
  CELLS="calvin-zipf"
fi

if [[ "$CELLS" == "calvin-zipf" || "$CELLS" == "all" ]]; then
  for seed in 1 2 3; do
    run_pair calvin zipf 83000 "$seed"
  done
fi
if [[ "$MODE" != "aa" && "$CELLS" == "all" ]]; then
  for seed in 1 2 3; do
    run_pair calvin uniform 70000 "$seed"
  done
  for seed in 1 2 3; do
    run_pair 2pc zipf 16000 "$seed"
  done
  for seed in 1 2 3; do
    run_pair 2pc uniform 23000 "$seed"
  done
fi

python3 - "$SUMMARY" "$INVALID_LOG" "$MODE" "$OUT" "$THRESHOLDS" <<'PY'
import json, os, sys

rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
invalid_rows = [json.loads(line) for line in open(sys.argv[2]) if line.strip()]
mode = sys.argv[3]
out = sys.argv[4]
thresholds_path = sys.argv[5]

print(f"invalid_runs {len(invalid_rows)}")
for row in invalid_rows:
    off = (row.get("offenders") or [{}])[0]
    print(
        f"invalid {row['cell']} s{row['seed']} {row['side']} try{row['attempt']} "
        f"offender={off.get('comm')} peak={off.get('peak_cpu')} held_ms={off.get('held_ms')}"
    )

# Prefer the valid attempt for each side. If both attempts are invalid,
# keep the last attempt and mark the pair invalid.
chosen = {}
for r in rows:
    key = (r["cell"], r["seed"], r["side"])
    prev = chosen.get(key)
    if prev is None:
        chosen[key] = r
        continue
    if r.get("valid") and not prev.get("valid"):
        chosen[key] = r
    elif r.get("valid") == prev.get("valid") and r.get("attempt", 0) >= prev.get("attempt", 0):
        chosen[key] = r

by = {}
for (cell, seed, side), r in chosen.items():
    by.setdefault((cell, seed), {})[side] = r

left, right = ("a", "b") if mode == "aa" else ("main", "branch")
fail = False
largest_success = 0.0
largest_ratio = 1.0
valid_pairs = 0
print(f"pair cell seed {left}_success {right}_success delta_pp {left}_p99 {right}_p99 p99_ratio valid")
pair_rows = []
for key in sorted(by):
    pair = by[key]
    if left not in pair or right not in pair:
        print("missing pair", key)
        fail = True
        continue
    a, b = pair[left], pair[right]
    asuc, bsuc = float(a["success_rate"]), float(b["success_rate"])
    ap = int(a.get("ok_p99_micros") or a.get("p99_micros") or 0)
    bp = int(b.get("ok_p99_micros") or b.get("p99_micros") or 0)
    delta = abs(bsuc - asuc) * 100
    ratio = (max(ap, bp) / min(ap, bp)) if ap and bp else 0
    pair_valid = a.get("valid") is True and b.get("valid") is True
    print(
        f"{key[0]} s{key[1]} {asuc:.4f} {bsuc:.4f} {delta:.3f} "
        f"{ap} {bp} {ratio:.3f} {pair_valid}"
    )
    if a.get("checker") is not True or b.get("checker") is not True:
        print(f"CHECKER FAIL {key[0]} seed {key[1]}")
        fail = True
    rec = {
        "cell": key[0],
        "seed": key[1],
        "left_success": asuc,
        "right_success": bsuc,
        "delta_pp": delta,
        "left_p99": ap,
        "right_p99": bp,
        "p99_ratio": ratio,
        "valid": pair_valid,
        "left_cpu": a.get("cpu"),
        "right_cpu": b.get("cpu"),
    }
    pair_rows.append(rec)
    if not pair_valid:
        print(f"INVALID PAIR {key[0]} seed {key[1]}")
        fail = True
        continue
    valid_pairs += 1
    largest_success = max(largest_success, delta)
    largest_ratio = max(largest_ratio, ratio)

summary = {
    "mode": mode,
    "invalid_runs": len(invalid_rows),
    "valid_pairs": valid_pairs,
    "largest_success_diff_pp": largest_success,
    "largest_p99_ratio": largest_ratio,
    "pairs": pair_rows,
}

if mode == "aa":
    success_pp = max(0.3, 1.5 * largest_success)
    p99_ratio = max(1.2, 1.5 * largest_ratio)
    summary["success_pp"] = success_pp
    summary["p99_ratio_limit"] = p99_ratio
    print(f"largest_aa_success_diff_pp {largest_success:.3f}")
    print(f"largest_aa_p99_ratio {largest_ratio:.3f}")
    print(f"chosen_success_pp {success_pp:.3f}")
    print(f"chosen_p99_ratio {p99_ratio:.3f}")
    if valid_pairs == 0:
        print("A/A produced no valid pairs")
        fail = True
else:
    if not os.path.exists(thresholds_path):
        print(f"missing thresholds {thresholds_path}")
        sys.exit(1)
    th = json.load(open(thresholds_path))
    success_pp = float(th["success_pp"])
    p99_ratio = float(th["p99_ratio"])
    summary["success_pp"] = success_pp
    summary["p99_ratio_limit"] = p99_ratio
    print(f"threshold_success_pp {success_pp:.3f}")
    print(f"threshold_p99_ratio {p99_ratio:.3f}")
    for rec in pair_rows:
        if not rec["valid"]:
            continue
        if rec["delta_pp"] > success_pp + 1e-12:
            print(f"SUCCESS REGRESSION {rec['cell']} seed {rec['seed']}")
            fail = True
        if rec["p99_ratio"] > p99_ratio + 1e-12:
            print(f"P99 REGRESSION {rec['cell']} seed {rec['seed']}")
            fail = True

with open(os.path.join(out, "summary.json"), "w") as f:
    json.dump(summary, f, indent=2)
    f.write("\n")
sys.exit(1 if fail else 0)
PY

echo "PAIRED HEADLINE DONE out=$OUT"
