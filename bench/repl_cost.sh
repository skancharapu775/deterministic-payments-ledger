#!/usr/bin/env bash
# Replication cost: Calvin sim-fsync knee points with Raft and 3 shard replicas.
# Unreplicated knees were Zipf and uniform escrow-off 40k/s, seeds 1-3.
set -euo pipefail
if [[ -z "${BENCH_CAFFEINATED:-}" ]]; then
  export BENCH_CAFFEINATED=1
  exec caffeinate -dims "$0" "$@"
fi
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
  echo "repl-cost: pmset does not report AC Power" >&2
  exit 1
fi
if ioreg -r -k AppleClamshellState -d 4 2>/dev/null | grep -q '"AppleClamshellState" = Yes'; then
  echo "repl-cost: lid is closed" >&2
  exit 1
fi

OUT="${OUT:-$ROOT/bench/results/repl-cost-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"

newest_result() {
  python3 - "$OUT" <<'PY'
import glob, os, sys
d = sys.argv[1]
files = [
    p for p in glob.glob(d + "/*.json")
    if not p.endswith(".checker.json") and not p.endswith(".stats.json")
]
files.sort(key=os.path.getmtime)
print(files[-1] if files else "")
PY
}

for seed in 1 2 3; do
  for payer in zipf uniform; do
    label="repl calvin wait-account escrow-off ${payer} 40k s${seed}"
    echo "=== $label ==="
    set +e
    MODE=sequencer PAYER="$payer" ZIPF_S=1.2 RATE=40000 SEED="$seed" DURATION=15s \
      CROSS_SHARD_PCT=50 INJECT_DELAY=500us FSYNC=sim FSYNC_SIM_LATENCY=1ms \
      WAIT_MODE=account ESCROW=off HOT_ACCOUNTS=10 HOT_PLACEMENT=hashed \
      RETRY_WINDOW=0s MAX_DRAIN=20s LABEL="$label" RESULTS_DIR="$OUT" \
      ./bench/run.sh
    set -e
    result="$(newest_result)"
    python3 - "$result" "$SUMMARY" <<'PY'
import json, sys
rec = json.load(open(sys.argv[1]))
m = rec["metrics"]
row = {
    "label": rec["label"],
    "timestamp": rec["timestamp"],
    "status": m.get("status"),
    "throughput_ok_per_sec": m.get("throughput_ok_per_sec"),
    "success_rate": m.get("success_rate"),
    "drain_seconds": m.get("drain_seconds"),
    "p99_micros": m.get("p99_micros"),
    "checker_pass": (rec.get("checker") or {}).get("pass"),
    "cpu_seconds": m.get("cpu_seconds"),
    "power": rec.get("power"),
}
with open(sys.argv[2], "a") as f:
    f.write(json.dumps(row) + "\n")
print(json.dumps({k: row[k] for k in ("label", "status", "throughput_ok_per_sec", "p99_micros", "drain_seconds", "checker_pass")}))
PY
  done
done
echo "REPL COST DONE out=$OUT"
