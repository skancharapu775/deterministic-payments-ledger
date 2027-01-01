#!/usr/bin/env bash
# Unreplicated Calvin wait-account knees at sim 3ms: Zipf then uniform.
# Starts at the previous headline rates (62k, 66k) and steps by 2k until a
# seed fails. If a start rate fails, steps down by 2k to find the all-seed
# rate. Single pass. Uses the default adaptive close rule.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"

OUT="${OUT:-$ROOT/bench/results/hysteresis-calvin-3ms-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

restore_index() {
  git checkout -- bench/results/index.csv
}

newest_result() {
  ls -t "$OUT"/*.json | grep -v checker | grep -v stats | head -1
}

append_single() {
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
    "rejections": m.get("rejections_by_reason") or {},
    "checker": chk.get("pass"),
    "dirty": (rec.get("git") or {}).get("dirty"),
    "commit": (rec.get("git") or {}).get("commit"),
    "rc": int(sys.argv[2]),
    "file": sys.argv[1],
}))
PY
}

sustained_single() {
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

run_single() {
  local payer="$1" rate="$2" seed="$3"
  local label="hysteresis calvin 3ms ${payer} ${rate} s${seed}"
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
  RATE="$rate" SEED="$seed" PAYER="$payer" FSYNC_SIM_LATENCY=3ms ESCROW=on \
    DURATION=15s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$OUT" \
    ./bench/headline-unrepl-run.sh
  rc=$?
  set -e
  restore_index
  newest="$(newest_result)"
  append_single "$newest" "$rc"
  echo "done $label rc=$rc file=$newest"
  if (( rc != 0 )); then
    echo "RUN FAIL $label rc=$rc" >&2
    return 1
  fi
  set +e
  sustained_single "$newest"
  sus=$?
  set -e
  if (( sus != 0 )); then
    echo "NOT SUSTAINED $label"
    return 2
  fi
  return 0
}

rate_passes() {
  local payer="$1" rate="$2"
  local seed
  for seed in 1 2 3; do
    rc=0
    run_single "$payer" "$rate" "$seed" || rc=$?
    if (( rc == 1 )); then
      echo "BUG OR HARNESS FAIL at ${payer} ${rate} s${seed}" >&2
      exit 1
    fi
    if (( rc == 2 )); then
      return 1
    fi
  done
  return 0
}

sweep_cell() {
  local payer="$1" start="$2"
  local rate="$start"
  if rate_passes "$payer" "$rate"; then
    echo "CELL PASS payer=$payer rate=$rate"
    rate=$((rate + 2000))
    while rate_passes "$payer" "$rate"; do
      echo "CELL PASS payer=$payer rate=$rate"
      rate=$((rate + 2000))
    done
    echo "CELL STOP payer=$payer fail_rate=$rate"
    return 0
  fi
  echo "CELL START FAIL payer=$payer rate=$rate; stepping down"
  rate=$((rate - 2000))
  while (( rate >= 2000 )); do
    if rate_passes "$payer" "$rate"; then
      echo "CELL PASS payer=$payer rate=$rate"
      echo "CELL STOP payer=$payer fail_rate=$((rate + 2000))"
      return 0
    fi
    echo "CELL FAIL payer=$payer rate=$rate; stepping down"
    rate=$((rate - 2000))
  done
  echo "CELL STOP payer=$payer fail_rate=$start no passing rate" >&2
  exit 1
}

sweep_cell zipf 62000
sweep_cell uniform 66000
echo "CALVIN 3MS KNEE DONE $OUT"
