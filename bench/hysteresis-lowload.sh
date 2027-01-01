#!/usr/bin/env bash
# Adaptive Calvin low-load latency: 1k/5k/10k, Zipf and uniform, seeds 1-3.
# 10s, same config as the Milestone 5 adaptive low-load table. Single pass.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"

OUT="${OUT:-$ROOT/bench/results/hysteresis-lowload-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

restore_index() {
  git checkout -- bench/results/index.csv
}

newest_result() {
  ls -t "$OUT"/*.json | grep -v checker | grep -v stats | head -1
}

append_point() {
  python3 - "$1" "$2" <<'PY' >>"$SUMMARY"
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
chk = rec.get("checker") or {}
print(json.dumps({
    "label": rec.get("label"),
    "payer": (rec.get("config") or {}).get("payer_mode"),
    "rate": (rec.get("config") or {}).get("rate_per_sec"),
    "seed": (rec.get("config") or {}).get("seed"),
    "status": m.get("status"),
    "ok_p50_micros": m.get("ok_p50_micros"),
    "ok_p99_micros": m.get("ok_p99_micros"),
    "success_rate": m.get("success_rate"),
    "drain_seconds": m.get("drain_seconds"),
    "checker": chk.get("pass"),
    "dirty": (rec.get("git") or {}).get("dirty"),
    "commit": (rec.get("git") or {}).get("commit"),
    "rc": int(sys.argv[2]),
    "file": sys.argv[1],
}))
PY
}

for payer in zipf uniform; do
  for rate in 1000 5000 10000; do
    for seed in 1 2 3; do
      label="hysteresis lowload ${payer} ${rate} s${seed}"
      echo "=== settle before $label ==="
      "$ROOT/bench/headline-settle.sh"
      restore_index
      if [[ -n "$(git status --porcelain)" ]]; then
        echo "tree dirty before $label" >&2
        git status --porcelain >&2
        exit 1
      fi
      echo "=== $label ==="
      set +e
      RATE="$rate" SEED="$seed" PAYER="$payer" FSYNC_SIM_LATENCY=1ms ESCROW=on \
        DURATION=10s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$OUT" \
        ./bench/headline-unrepl-run.sh
      rc=$?
      set -e
      restore_index
      newest="$(newest_result)"
      append_point "$newest" "$rc"
      echo "done $label rc=$rc file=$newest"
      if (( rc != 0 )); then
        echo "RUN FAIL $label rc=$rc" >&2
        exit 1
      fi
    done
  done
done
echo "LOWLOAD DONE $OUT"
