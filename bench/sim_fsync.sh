#!/usr/bin/env bash
# Simulated per-node fsync sweeps. Each log sleeps --fsync-sim-latency on its
# own. Sweeps start at 1k and stop at the first point that is not sustained.
# A saturated point is bounded by --max-drain 20s. Results are never overwritten.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi

if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
  echo "sim-fsync: pmset does not report AC Power" >&2
  pmset -g batt >&2 || true
  exit 1
fi

DURATION="${DURATION:-15s}"
RATES=(${RATES:-1000 2000 4000 6000 8000 12000 16000 20000 30000 40000})
OUT="${OUT:-$ROOT/bench/results/sim-fsync-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

newest_result() {
  python3 - <<'PY'
import glob, os
files = [p for p in glob.glob("bench/results/*.json") if not p.endswith(".checker.json")]
files.sort(key=os.path.getmtime)
print(files[-1] if files else "")
PY
}

already() {
  python3 - "$SUMMARY" "$1" <<'PY'
import json, sys
path, label = sys.argv[1], sys.argv[2]
for line in open(path):
    if line.strip() and json.loads(line).get("label") == label:
        sys.exit(0)
sys.exit(1)
PY
}

sustained_label() {
  python3 - "$SUMMARY" "$1" <<'PY'
import json, sys
path, label = sys.argv[1], sys.argv[2]
row = None
for line in open(path):
    if line.strip() and json.loads(line).get("label") == label:
        row = json.loads(line)
if row is None:
    sys.exit(1)
status = row.get("status") or ""
drain = float(row.get("drain_seconds") or 0)
p99 = int(row.get("p99_micros") or 0)
success = float(row.get("success_rate") or 0)
ok = status == "drained" and drain < 1 and p99 < 100_000 and success >= 0.99
print(("sustained" if ok else "stop"), label, status, f"drain={drain:.3f}", f"p99_us={p99}", f"success={success:.4f}")
sys.exit(0 if ok else 1)
PY
}

collect() {
  python3 - "$1" "$2" "$SUMMARY" <<'PY'
import json, os, sys
label, result, summary = sys.argv[1:4]
rec = json.load(open(result))
ts = rec["timestamp"]
false_rate = None
checker_path = f"bench/results/{ts}.checker.json"
if os.path.exists(checker_path):
    escrow = (json.load(open(checker_path)).get("escrow") or {})
    false_rate = escrow.get("false_rejection_rate")
m = rec["metrics"]
cfg = rec["config"]
dur = float(cfg.get("duration_sec") or 0)
drain = float(m.get("drain_seconds") or 0)
wall = dur + drain
row = {
    "label": label,
    "timestamp": ts,
    "commit": rec.get("git", {}).get("commit"),
    "power": rec.get("power"),
    "protocol": cfg.get("protocol") or cfg.get("mode"),
    "policy": cfg.get("twopc_policy"),
    "prepare": cfg.get("twopc_prepare"),
    "wait_mode": cfg.get("wait_mode"),
    "escrow": cfg.get("escrow"),
    "twopc_escrow": cfg.get("twopc_escrow"),
    "fsync": cfg.get("fsync"),
    "fsync_sim_latency": cfg.get("fsync_sim_latency"),
    "seed": cfg.get("seed"),
    "rate": cfg.get("rate_per_sec"),
    "payer": cfg.get("payer_mode"),
    "cross_shard_pct": cfg.get("cross_shard_pct"),
    "status": m.get("status"),
    "window_ok_per_sec": m.get("throughput_ok_per_sec"),
    "wall_ok_per_sec": (m.get("ok") or 0) / wall if wall > 0 else None,
    "success_rate": m.get("success_rate"),
    "lock_conflicts": m.get("lock_conflicts"),
    "drain_seconds": drain,
    "p50_micros": m.get("p50_micros"),
    "p99_micros": m.get("p99_micros"),
    "p999_micros": m.get("p999_micros"),
    "rejections": m.get("rejections_by_reason"),
    "false_rejection_rate": false_rate,
    "checker_pass": (rec.get("checker") or {}).get("pass"),
    "cpu_seconds": m.get("cpu_seconds"),
}
with open(summary, "a") as f:
    f.write(json.dumps(row) + "\n")
print(json.dumps({k: row[k] for k in ("label", "status", "window_ok_per_sec", "success_rate", "p99_micros", "drain_seconds", "checker_pass")}))
PY
}

run_point() {
  local label="$1"
  if already "$label"; then
    echo "skip $label"
    return 0
  fi
  if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
    echo "sim-fsync: left AC Power; stopping" >&2
    exit 1
  fi
  echo "=== $label ==="
  local before
  before="$(newest_result)"
  set +e
  LABEL="$label" DURATION="$DURATION" HOT_PLACEMENT=hashed HOT_ACCOUNTS=10 \
    RETRY_WINDOW=0s FSYNC=sim FSYNC_SIM_LATENCY="$LAT" INJECT_DELAY=500us \
    CROSS_SHARD_PCT=50 SEED="$SEED" PAYER="$PAYER" ZIPF_S=1.2 \
    MODE="$MODE" RATE="$RATE" ESCROW="$ESCROW" \
    WAIT_MODE=account WAIT_STATS=off \
    TWOPC_PREPARE="$TWOPC_PREPARE" TWOPC_POLICY="$TWOPC_POLICY" \
    TWOPC_ESCROW="$TWOPC_ESCROW" MAX_DRAIN=20s \
    ./bench/run.sh
  local rc=$?
  set -e
  local result
  result="$(newest_result)"
  if [[ -z "$result" || "$result" == "$before" ]]; then
    echo "no result for $label rc=$rc" >&2
    return 1
  fi
  if python3 - "$result" <<'PY'
import json, sys
status = json.load(open(sys.argv[1]))["metrics"].get("status") or ""
sys.exit(0 if status.startswith("aborted") else 1)
PY
  then
    echo "aborted $label; not recording a sweep point" >&2
    if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
      echo "sim-fsync: left AC Power after abort" >&2
      exit 1
    fi
    return 0
  fi
  collect "$label" "$result"
}

sweep() {
  local prefix="$1"
  for RATE in "${RATES[@]}"; do
    run_point "$prefix ${RATE}"
    if ! sustained_label "$prefix ${RATE}"; then
      echo "STOP $prefix at $RATE"
      break
    fi
  done
}

if [[ "${PHASE:-sweep}" == "sweep" || "${PHASE:-sweep}" == "all" ]]; then
  for lat in 1ms 3ms; do
    LAT="$lat"
    for seed in 1 2 3; do
      SEED="$seed"
      for payer in zipf uniform; do
        PAYER="$payer"
        for esc in off on; do
          MODE=sequencer ESCROW="$esc" TWOPC_ESCROW=off TWOPC_PREPARE=sequential TWOPC_POLICY=wait-sorted
          sweep "sim ${lat} seed${seed} calvin wait-account escrow-${esc} ${payer} cross50"
          MODE=2pc ESCROW=off TWOPC_ESCROW="$esc" TWOPC_PREPARE=parallel TWOPC_POLICY=no-wait
          sweep "sim ${lat} seed${seed} 2pc no-wait escrow-${esc} ${payer} cross50"
          MODE=2pc ESCROW=off TWOPC_ESCROW="$esc" TWOPC_PREPARE=parallel TWOPC_POLICY=wait-die
          sweep "sim ${lat} seed${seed} 2pc wait-die escrow-${esc} ${payer} cross50"
        done
      done
    done
  done
fi

# False-rejection comparison: static vs static-periodic vs escrow on at one rate
# below every sim-1ms capacity knee (same rule as phase C c5).
if [[ "${PHASE:-sweep}" == "e2" || "${PHASE:-sweep}" == "all" ]]; then
  LAT=1ms
  E2_RATE="${E2_RATE:-$("$ROOT/bench/compute_sim_e2_rate.py" "$SUMMARY")}"
  echo "E2 sim 1ms rate=$E2_RATE (below knee)"
  PAYER=zipf
  MODE=sequencer
  TWOPC_ESCROW=off
  TWOPC_PREPARE=sequential
  TWOPC_POLICY=wait-sorted
  WAIT_MODE=account
  RATE="$E2_RATE"
  for esc in static static-periodic on; do
    for seed in 1 2 3; do
      SEED="$seed"
      ESCROW="$esc"
      run_point "sim 1ms e2 ${esc} zipf cross50 seed${seed} ${E2_RATE}"
    done
  done
fi

echo "SIM SWEEP DONE out=$OUT phase=${PHASE:-sweep}"
