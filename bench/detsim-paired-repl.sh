#!/usr/bin/env bash
# Paired replicated sustain at about 90% of the replicated Calvin knee.
# Calvin zipf 24k and uniform 22k, seeds 1-3, main versus branch.
# Every run records processes above 10% CPU every 100 ms and sets
# GODEBUG=gctrace=1. A run is invalid if any outside process stays above
# 50% CPU for more than 1 s during load. Invalid runs stay and are
# repeated. Each side gets at most 3 attempts. Only valid pairs are
# compared. A cell with fewer than 2 valid pairs reports raw numbers
# and no pass/fail verdict.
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

STAGE="${STAGE:-stage1}"
OUT="${OUT:-$BRANCH_ROOT/bench/results/detsim-${STAGE}-paired-repl-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
INVALID_LOG="$OUT/invalid.jsonl"
touch "$SUMMARY" "$INVALID_LOG"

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
  local root="$1" side="$2" payer="$3" rate="$4" seed="$5" attempt="$6"
  local cell="calvin-${payer}-${rate}"
  local label="detsim ${STAGE} paired-repl ${side} calvin 1ms ${payer} ${rate} s${seed} try${attempt}"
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
  (
    cd "$root"
    MODE=sequencer PAYER="$payer" ZIPF_S=1.2 RATE="$rate" SEED="$seed" DURATION=15s \
      CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
      WAIT_MODE=account ESCROW=on HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed \
      RETRY_WINDOW=0s MAX_DRAIN=20s \
      LABEL="$label" RESULTS_DIR="$dest" ./bench/run.sh
  ) >"$dest/harness.log" 2>&1
  rc=$?
  set -e
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  restore_index
  cat "$dest/harness.log"
  if (( rc != 0 )); then
    echo "run failed $label rc=$rc" >&2
    return 1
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
  local root="$1" side="$2" payer="$3" rate="$4" seed="$5"
  local attempt
  for attempt in 1 2 3; do
    if run_once "$root" "$side" "$payer" "$rate" "$seed" "$attempt"; then
      return 0
    fi
    if (( attempt < 3 )); then
      echo "=== retry $side calvin-${payer}-${rate} s${seed} after invalid or failed attempt ${attempt} ==="
    fi
  done
  return 0
}

run_pair() {
  local payer="$1" rate="$2" seed="$3"
  if (( seed % 2 == 1 )); then
    run_side "$MAIN_ROOT" main "$payer" "$rate" "$seed"
    run_side "$BRANCH_ROOT" branch "$payer" "$rate" "$seed"
  else
    run_side "$BRANCH_ROOT" branch "$payer" "$rate" "$seed"
    run_side "$MAIN_ROOT" main "$payer" "$rate" "$seed"
  fi
}

for seed in 1 2 3; do
  run_pair zipf 24000 "$seed"
done
for seed in 1 2 3; do
  run_pair uniform 22000 "$seed"
done

python3 - "$SUMMARY" "$INVALID_LOG" "$OUT" <<'PY'
import json, os, sys

rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
invalid_rows = [json.loads(line) for line in open(sys.argv[2]) if line.strip()]
out = sys.argv[3]

print(f"invalid_runs {len(invalid_rows)}")
for row in invalid_rows:
    off = (row.get("offenders") or [{}])[0]
    print(
        f"invalid {row['cell']} s{row['seed']} {row['side']} try{row['attempt']} "
        f"offender={off.get('comm')} peak={off.get('peak_cpu')} held_ms={off.get('held_ms')}"
    )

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

by_cell = {}
print("pair cell seed main_success branch_success delta_pp main_p99 branch_p99 p99_ratio valid")
pair_rows = []
for (cell, seed, side), r in chosen.items():
    by_cell.setdefault(cell, {}).setdefault(seed, {})[side] = r

fail = False
raw_only = False
for cell in sorted(by_cell):
    valid_pairs = 0
    for seed in sorted(by_cell[cell]):
        pair = by_cell[cell][seed]
        if "main" not in pair or "branch" not in pair:
            print("missing pair", cell, seed)
            fail = True
            continue
        a, b = pair["main"], pair["branch"]
        asuc, bsuc = float(a["success_rate"]), float(b["success_rate"])
        ap = int(a.get("ok_p99_micros") or a.get("p99_micros") or 0)
        bp = int(b.get("ok_p99_micros") or b.get("p99_micros") or 0)
        delta = abs(bsuc - asuc) * 100
        ratio = (max(ap, bp) / min(ap, bp)) if ap and bp else 0
        pair_valid = a.get("valid") is True and b.get("valid") is True
        print(
            f"{cell} s{seed} {asuc:.4f} {bsuc:.4f} {delta:.3f} "
            f"{ap} {bp} {ratio:.3f} {pair_valid}"
        )
        rec = {
            "cell": cell,
            "seed": seed,
            "main_success": asuc,
            "branch_success": bsuc,
            "delta_pp": delta,
            "main_p99": ap,
            "branch_p99": bp,
            "p99_ratio": ratio,
            "valid": pair_valid,
            "main_status": a.get("status"),
            "branch_status": b.get("status"),
            "main_checker": a.get("checker"),
            "branch_checker": b.get("checker"),
        }
        pair_rows.append(rec)
        if a.get("checker") is not True or b.get("checker") is not True:
            print(f"CHECKER FAIL {cell} seed {seed}")
            fail = True
        if pair_valid:
            valid_pairs += 1
    print(f"cell {cell} valid_pairs {valid_pairs}")
    if valid_pairs < 2:
        print(f"RAW ONLY {cell}: fewer than 2 valid pairs; no pass/fail verdict")
        raw_only = True

summary = {
    "invalid_runs": len(invalid_rows),
    "raw_only": raw_only,
    "pairs": pair_rows,
}
with open(os.path.join(out, "summary.json"), "w") as f:
    json.dump(summary, f, indent=2)
    f.write("\n")
sys.exit(1 if fail else 0)
PY

echo "PAIRED REPL DONE out=$OUT"
