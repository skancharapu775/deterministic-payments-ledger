#!/usr/bin/env bash
# Unreplicated Calvin wait-account + escrow knee. Single pass per seed.
# Starts at the Milestone 3 rates and steps by 2k. Dual load generators
# take over when one generator cannot offer the rate. Results are never deleted.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"

OUT="${OUT:-$ROOT/bench/results/headline-calvin-$(date -u +%Y%m%dT%H%M%SZ)}"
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
  python3 - "$1" "$2" "$3" "$4" <<'PY' >>"$SUMMARY"
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
chk = rec.get("checker") or {}
print(json.dumps({
    "label": rec.get("label"),
    "lat": sys.argv[3],
    "payer": (rec.get("config") or {}).get("payer_mode"),
    "rate": (rec.get("config") or {}).get("rate_per_sec"),
    "seed": (rec.get("config") or {}).get("seed"),
    "generators": 1,
    "status": m.get("status"),
    "ok_p50_micros": m.get("ok_p50_micros"),
    "ok_p99_micros": m.get("ok_p99_micros"),
    "success_rate": m.get("success_rate"),
    "drain_seconds": m.get("drain_seconds"),
    "scheduled": m.get("scheduled"),
    "completed": m.get("completed"),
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

loadgen_capped() {
  python3 - "$1" "$2" <<'PY'
import json, sys
rec = json.load(open(sys.argv[1]))
rate = float(sys.argv[2])
scheduled = float((rec.get("metrics") or {}).get("scheduled") or 0)
offered = rate * 15.0
sys.exit(0 if scheduled < 0.99 * offered else 1)
PY
}

run_single() {
  local lat="$1" payer="$2" rate="$3" seed="$4"
  local label="headline calvin ${lat} ${payer} ${rate} s${seed} single"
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
  RATE="$rate" SEED="$seed" PAYER="$payer" FSYNC_SIM_LATENCY="$lat" ESCROW=on \
    DURATION=15s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$OUT" \
    ./bench/headline-unrepl-run.sh
  rc=$?
  set -e
  restore_index
  newest="$(newest_result)"
  append_single "$newest" "$rc" "$lat" "$seed"
  echo "done $label rc=$rc file=$newest"
  if (( rc != 0 )); then
    echo "RUN FAIL $label rc=$rc" >&2
    return 1
  fi
  set +e
  loadgen_capped "$newest" "$rate"
  cap=$?
  if (( cap == 0 )); then
    echo "LOADGEN CAP $label"
    return 3
  fi
  sustained_single "$newest"
  sus=$?
  if (( sus != 0 )); then
    echo "NOT SUSTAINED $label"
    return 2
  fi
  set -e
  return 0
}

run_dual() {
  local lat="$1" payer="$2" rate="$3" seed="$4"
  local label="headline calvin ${lat} ${payer} ${rate} s${seed} dual"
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
  RATE="$rate" SEED="$seed" PAYER="$payer" FSYNC_SIM_LATENCY="$lat" ESCROW=on \
    DURATION=15s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$OUT" \
    ./bench/headline-unrepl-dual.sh
  rc=$?
  set -e
  restore_index
  echo "done $label rc=$rc"
  if (( rc == 2 )); then
    echo "NOT SUSTAINED $label"
    return 2
  fi
  if (( rc != 0 )); then
    echo "RUN FAIL $label rc=$rc" >&2
    return 1
  fi
  return 0
}

sweep_cell() {
  local lat="$1" payer="$2" start="$3"
  local rate="$start"
  local generators=1
  local stepped_down=0
  while true; do
    local failed=0
    for seed in 1 2 3; do
      rc=0
      if (( generators == 1 )); then
        run_single "$lat" "$payer" "$rate" "$seed" || rc=$?
        if (( rc == 3 )); then
          echo "CELL SWITCH dual lat=$lat payer=$payer rate=$rate"
          generators=2
          rc=0
          run_dual "$lat" "$payer" "$rate" "$seed" || rc=$?
        fi
      else
        run_dual "$lat" "$payer" "$rate" "$seed" || rc=$?
      fi
      if (( rc == 1 )); then
        echo "BUG OR HARNESS FAIL at $lat $payer $rate s$seed" >&2
        exit 1
      fi
      if (( rc == 2 )); then
        failed=1
        break
      fi
    done
    if (( failed )); then
      if (( rate == start && stepped_down == 0 )); then
        echo "CELL START FAIL lat=$lat payer=$payer rate=$rate; stepping down"
        rate=$((rate - 2000))
        stepped_down=1
        generators=1
        if (( rate < 2000 )); then
          echo "CELL STOP lat=$lat payer=$payer fail_rate=$start"
          return 0
        fi
        continue
      fi
      echo "CELL STOP lat=$lat payer=$payer generators=$generators fail_rate=$rate"
      return 0
    fi
    echo "CELL PASS lat=$lat payer=$payer generators=$generators rate=$rate"
    rate=$((rate + 2000))
    stepped_down=1
  done
}

sweep_cell 1ms zipf 40000
sweep_cell 1ms uniform 40000
sweep_cell 3ms zipf 40000
sweep_cell 3ms uniform 30000

echo "CALVIN KNEE DONE out=$OUT"
