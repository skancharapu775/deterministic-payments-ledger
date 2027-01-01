#!/usr/bin/env bash
# Fixed 5ms epoch knee for Calvin uniform sim 1ms. Starts at 50k, which the
# earlier control already sustained, and steps by 2k until a seed fails.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"

OUT="${OUT:-$ROOT/bench/results/hysteresis-fixed-$(date -u +%Y%m%dT%H%M%SZ)}"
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
    "rate": (rec.get("config") or {}).get("rate_per_sec"),
    "seed": (rec.get("config") or {}).get("seed"),
    "status": m.get("status"),
    "ok_p99_micros": m.get("ok_p99_micros"),
    "success_rate": m.get("success_rate"),
    "drain_seconds": m.get("drain_seconds"),
    "rejections": m.get("rejections_by_reason") or {},
    "checker": chk.get("pass"),
    "dirty": (rec.get("git") or {}).get("dirty"),
    "commit": (rec.get("git") or {}).get("commit"),
    "rc": int(sys.argv[2]),
    "file": sys.argv[1],
}))
PY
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

rate="${START_RATE:-50000}"
while true; do
  failed=0
  for seed in 1 2 3; do
    label="hysteresis fixed5 calvin 1ms uniform ${rate} s${seed}"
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
    RATE="$rate" SEED="$seed" PAYER=uniform FSYNC_SIM_LATENCY=1ms ESCROW=on \
      FIXED_EPOCHS=1 DURATION=15s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$OUT" \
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
    set +e
    sustained "$newest"
    sus=$?
    set -e
    if (( sus != 0 )); then
      echo "NOT SUSTAINED $label"
      failed=1
      break
    fi
    echo "SUSTAINED $label"
  done
  if (( failed )); then
    echo "FIXED KNEE STOP fail_rate=$rate"
    break
  fi
  echo "FIXED KNEE PASS rate=$rate"
  rate=$((rate + 2000))
done
echo "FIXED KNEE DONE $OUT"
