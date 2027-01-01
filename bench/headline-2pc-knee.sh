#!/usr/bin/env bash
# 2PC wait-die + escrow knee on current main. Single pass per seed.
# 1ms starts at zipf 18k / uniform 22k. 3ms starts at zipf 6k / uniform 12k.
# Step up by 2k until a seed fails. Results are never deleted.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export GOMODCACHE="${GOMODCACHE:-/Users/siddharthkancharapu/go/pkg/mod}"

OUT="${OUT:-$ROOT/bench/results/headline-2pc-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

restore_index() {
  git checkout -- bench/results/index.csv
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

run_one() {
  local lat="$1" payer="$2" rate="$3" seed="$4" escrow="$5"
  local label="headline 2pc ${lat} ${payer} ${rate} s${seed} escrow-${escrow}"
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
  MODE=2pc PAYER="$payer" ZIPF_S=1.2 RATE="$rate" SEED="$seed" DURATION=15s \
    CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY="$lat" \
    TWOPC_PREPARE=parallel TWOPC_POLICY=wait-die TWOPC_ESCROW="$escrow" ESCROW=off \
    HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed RETRY_WINDOW=0s \
    WAIT_MODE=account WAIT_STATS=off MAX_DRAIN=20s COORDINATORS=2 \
    LABEL="$label" RESULTS_DIR="$OUT" ./bench/run.sh
  rc=$?
  set -e
  restore_index
  newest="$(ls -t "$OUT"/*.json | grep -v checker | grep -v stats | head -1)"
  python3 - "$newest" "$rc" "$lat" "$escrow" <<'PY' >>"$SUMMARY"
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
chk = rec.get("checker") or {}
inv = {i.get("id"): i.get("pass") for i in chk.get("invariants") or []}
print(json.dumps({
    "label": rec.get("label"),
    "lat": sys.argv[3],
    "escrow": sys.argv[4],
    "payer": (rec.get("config") or {}).get("payer_mode"),
    "rate": (rec.get("config") or {}).get("rate_per_sec"),
    "seed": (rec.get("config") or {}).get("seed"),
    "status": m.get("status"),
    "ok_p50_micros": m.get("ok_p50_micros"),
    "ok_p99_micros": m.get("ok_p99_micros"),
    "success_rate": m.get("success_rate"),
    "drain_seconds": m.get("drain_seconds"),
    "scheduled": m.get("scheduled"),
    "completed": m.get("completed"),
    "checker": chk.get("pass"),
    "atomic": inv.get("ATOMIC"),
    "dirty": (rec.get("git") or {}).get("dirty"),
    "commit": (rec.get("git") or {}).get("commit"),
    "rc": int(sys.argv[2]),
    "file": sys.argv[1],
}))
PY
  echo "done $label rc=$rc file=$newest"
  if (( rc != 0 )); then
    echo "RUN FAIL $label rc=$rc" >&2
    return 1
  fi
  set +e
  sustained "$newest"
  sus=$?
  if (( sus != 0 )); then
    echo "NOT SUSTAINED $label"
    return 2
  fi
  set -e
  return 0
}

sweep_cell() {
  local lat="$1" payer="$2" start="$3" escrow="$4"
  local rate="$start"
  while true; do
    local failed=0
    for seed in 1 2 3; do
      rc=0
      run_one "$lat" "$payer" "$rate" "$seed" "$escrow" || rc=$?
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
      echo "CELL STOP lat=$lat payer=$payer escrow=$escrow fail_rate=$rate"
      return 0
    fi
    echo "CELL PASS lat=$lat payer=$payer escrow=$escrow rate=$rate"
    rate=$((rate + 2000))
  done
}

# 1. 2PC knee with escrow.
# Already measured: 1ms zipf 18k pass / 20k fail; 1ms uniform 26k pass / 28k fail.
if [[ "${SKIP_1MS:-}" != "1" ]]; then
  sweep_cell 1ms zipf 18000 on
  sweep_cell 1ms uniform 22000 on
fi
sweep_cell 3ms zipf 6000 on
sweep_cell 3ms uniform 12000 on

echo "2PC KNEE DONE out=$OUT"
