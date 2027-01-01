#!/usr/bin/env bash
# Declared repeats of the Calvin zipf 92k seed 1 pair.
# Main first, then branch, twice. Each run records processes above 10% CPU
# every 100 ms and sets GODEBUG=gctrace=1.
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

OUT="${OUT:-$BRANCH_ROOT/bench/results/detsim-stage0-seed1-repeats-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

restore_index() {
  git -C "$BRANCH_ROOT" checkout -- bench/results/index.csv
  git -C "$MAIN_ROOT" checkout -- bench/results/index.csv 2>/dev/null || true
}

newest_result() {
  ls -t "$1"/*.json | grep -v checker | grep -v stats | head -1
}

run_one() {
  local root="$1" side="$2" repeat="$3"
  local label="detsim stage0 seed1 repeat ${repeat} ${side} calvin 1ms zipf 92000 s1"
  local dest="$OUT/repeat-${repeat}-${side}"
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
    RATE=92000 SEED=1 PAYER=zipf FSYNC_SIM_LATENCY=1ms ESCROW=on \
      DURATION=15s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$dest" \
      ./bench/headline-unrepl-run.sh
  ) >"$dest/harness.log" 2>&1
  rc=$?
  set -e
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  restore_index
  newest="$(newest_result "$dest")"
  python3 - "$newest" "$rc" "$side" "$repeat" "$dest" <<'PY' >>"$SUMMARY"
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
print(json.dumps({
    "repeat": int(sys.argv[4]),
    "side": sys.argv[3],
    "label": rec.get("label"),
    "success_rate": m.get("success_rate"),
    "ok_p99_micros": m.get("ok_p99_micros"),
    "p99_micros": m.get("p99_micros"),
    "status": m.get("status"),
    "drain_seconds": m.get("drain_seconds"),
    "overloaded": (m.get("rejections_by_reason") or {}).get("overloaded", 0),
    "checker": (rec.get("checker") or {}).get("pass"),
    "dirty": (rec.get("git") or {}).get("dirty"),
    "commit": (rec.get("git") or {}).get("commit"),
    "rc": int(sys.argv[2]),
    "file": sys.argv[1],
    "cpu": sys.argv[5] + "/cpu-sample.txt",
}))
PY
  cat "$dest/harness.log"
  if (( rc != 0 )); then
    echo "run failed $label rc=$rc" >&2
    exit 1
  fi
}

# Declared in advance: two further seed-1 pairs, main first both times.
for repeat in 1 2; do
  run_one "$MAIN_ROOT" main "$repeat"
  run_one "$BRANCH_ROOT" branch "$repeat"
done

echo "SEED1 REPEATS DONE out=$OUT"
