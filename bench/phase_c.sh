#!/usr/bin/env bash
# Phase C fair comparison. One point per run.sh invocation. Sweeps start at
# 1k and stop at the first point that is not sustained: drain under 1s, p99
# under 100ms, and success rate at least 99%. Results are never overwritten.
# OUT can be reused to resume; labels already in points.jsonl are skipped.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

require_ac() {
  if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
    echo "phase-c: pmset does not report AC Power; stopping" >&2
    pmset -g batt >&2 || true
    exit 1
  fi
}
require_ac

DURATION="${DURATION:-15s}"
RATES=(${RATES:-1000 2000 4000 6000 8000 12000 16000 20000 30000 40000})
OUT="${OUT:-$ROOT/bench/results/phase-c-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"
SUMMARY="$OUT/points.jsonl"
touch "$SUMMARY"
echo "$OUT" >"$ROOT/bench/results/phase-c-latest.txt"

point_row() {
  python3 - "$SUMMARY" "$1" <<'PY'
import json, sys
path, label = sys.argv[1], sys.argv[2]
found = None
for line in open(path):
    if not line.strip():
        continue
    row = json.loads(line)
    if row.get("label") == label:
        found = row
if found is None:
    sys.exit(1)
print(json.dumps(found))
PY
}

sustained_label() {
  local label="$1"
  python3 - "$SUMMARY" "$label" <<'PY'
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

newest_result() {
  python3 - <<'PY'
import glob, os
files = [p for p in glob.glob("bench/results/*.json") if not p.endswith(".checker.json")]
files.sort(key=os.path.getmtime)
print(files[-1] if files else "")
PY
}

already() {
  point_row "$1" >/dev/null 2>&1
}

collect() {
  local label="$1" result="$2"
  python3 - "$label" "$result" "$SUMMARY" <<'PY'
import glob, json, os, sys
label, result, summary = sys.argv[1:4]
rec = json.load(open(result))
ts = rec["timestamp"]
logs = {}
for path in glob.glob(f"bench/results/{ts}.logs/*.stats.json") + glob.glob(f"bench/results/{ts}.epochs.log.stats.json"):
    logs[os.path.basename(path)] = json.load(open(path))
waits = []
for path in sorted(glob.glob(f"bench/results/{ts}.logs/shard-*.log")):
    waits_n = blocked = pending = flips = lines = 0
    with open(path, errors="replace") as f:
        for line in f:
            if "wait-stats" not in line:
                continue
            lines += 1
            parts = dict(item.split("=", 1) for item in line.split() if "=" in item)
            waits_n += int(float(parts.get("waits", 0)))
            blocked += int(float(parts.get("blocked_ns", 0)))
            pending += int(float(parts.get("pending_accounts", 0)))
            flips += int(float(parts.get("direction_flips", 0)))
    waits.append({"log": os.path.basename(path), "epochs": lines, "waits": waits_n, "blocked_ns": blocked, "pending_accounts": pending, "direction_flips": flips})
false_rate = None
checker_path = f"bench/results/{ts}.checker.json"
if os.path.exists(checker_path):
    checker = json.load(open(checker_path))
    escrow = checker.get("escrow") or {}
    if "false_rejection_rate" in escrow:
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
    "dirty": rec.get("git", {}).get("dirty"),
    "power": rec.get("power"),
    "protocol": cfg.get("protocol") or cfg.get("mode"),
    "policy": cfg.get("twopc_policy"),
    "prepare": cfg.get("twopc_prepare"),
    "wait_mode": cfg.get("wait_mode"),
    "escrow": cfg.get("escrow"),
    "twopc_escrow": cfg.get("twopc_escrow"),
    "fsync": cfg.get("fsync"),
    "placement": cfg.get("hot_placement"),
    "delay": cfg.get("inject_delay"),
    "seed": cfg.get("seed"),
    "rate": cfg.get("rate_per_sec"),
    "payer": cfg.get("payer_mode"),
    "zipf_s": cfg.get("zipf_s"),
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
    "logs": logs,
    "wait_stats": waits,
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
  echo "=== $label ==="
  local before
  before="$(newest_result)"
  set +e
  LABEL="$label" DURATION="$DURATION" HOT_PLACEMENT=hashed HOT_ACCOUNTS=10 \
    RETRY_WINDOW=0s FSYNC="${FSYNC:-on}" INJECT_DELAY="${INJECT_DELAY:-500us}" \
    CROSS_SHARD_PCT="${CROSS_SHARD_PCT:-50}" SEED="${SEED:-1}" \
    PAYER="${PAYER:-zipf}" ZIPF_S="${ZIPF_S:-1.2}" \
    MODE="$MODE" RATE="$RATE" ESCROW="${ESCROW:-off}" \
    WAIT_MODE="${WAIT_MODE:-shard}" WAIT_STATS="${WAIT_STATS:-off}" \
    TWOPC_PREPARE="${TWOPC_PREPARE:-sequential}" TWOPC_POLICY="${TWOPC_POLICY:-wait-sorted}" \
    TWOPC_ESCROW="${TWOPC_ESCROW:-off}" \
    ./bench/run.sh
  local rc=$?
  set -e
  local result
  result="$(newest_result)"
  if [[ -z "$result" || "$result" == "$before" ]]; then
    echo "no result for $label rc=$rc" >&2
    return 1
  fi
  collect "$label" "$result"
  require_ac
  if (( rc != 0 )); then
    echo "run rc=$rc for $label" >&2
    if python3 - "$result" <<'PY'
import json, sys
rec = json.load(open(sys.argv[1]))
status = (rec.get("metrics") or {}).get("status") or ""
sys.exit(0 if "battery" in status else 1)
PY
    then
      echo "phase-c: run switched to battery; stopping" >&2
      exit 1
    fi
  fi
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

payer_tag() {
  if [[ "${PAYER}" == "uniform" ]]; then echo uniform; else echo "zipf${ZIPF_S}"; fi
}

reset_defaults() {
  SEED=1
  FSYNC=on
  INJECT_DELAY=500us
  CROSS_SHARD_PCT=50
  ZIPF_S=1.2
  WAIT_MODE=shard
  WAIT_STATS=off
  ESCROW=off
  TWOPC_ESCROW=off
  TWOPC_PREPARE=sequential
  TWOPC_POLICY=wait-sorted
}

# C1 Calvin wait-mode shard vs account.
if [[ "${PHASE:-all}" == "all" || "${PHASE}" == "c1" ]]; then
  for wait in shard account; do
    for esc in off on; do
      for payer in zipf uniform; do
        reset_defaults
        WAIT_MODE="$wait" ESCROW="$esc" PAYER="$payer" MODE=sequencer WAIT_STATS=on
        sweep "phase-c c1 calvin wait-${WAIT_MODE} escrow-${ESCROW} $(payer_tag) cross50"
      done
    done
  done
fi

# C2 2PC variants.
if [[ "${PHASE:-all}" == "all" || "${PHASE}" == "c2" ]]; then
  for spec in "sequential wait-sorted" "parallel no-wait" "parallel wait-die"; do
    prep="${spec%% *}"
    pol="${spec##* }"
    for esc in off on; do
      for payer in zipf uniform; do
        reset_defaults
        MODE=2pc PAYER="$payer" TWOPC_PREPARE="$prep" TWOPC_POLICY="$pol" TWOPC_ESCROW="$esc"
        sweep "phase-c c2 2pc ${prep} ${pol} escrow-${esc} $(payer_tag) cross50"
      done
    done
  done
  python3 - "$SUMMARY" "$OUT/strongest-2pc.txt" <<'PY'
import json, sys
summary, dest = sys.argv[1], sys.argv[2]
best = {}
for line in open(summary):
    if not line.strip():
        continue
    row = json.loads(line)
    if not str(row.get("label", "")).startswith("phase-c c2 "):
        continue
    status = row.get("status") or ""
    drain = float(row.get("drain_seconds") or 0)
    p99 = int(row.get("p99_micros") or 0)
    success = float(row.get("success_rate") or 0)
    if not (status == "drained" and drain < 1 and p99 < 100_000 and success >= 0.99):
        continue
    key = (row.get("prepare"), row.get("policy"))
    rate = float(row.get("rate") or 0)
    best[key] = max(best.get(key, 0), rate)
if not best:
    open(dest, "w").write("parallel no-wait\n")
    print("no sustained 2PC point; defaulting to parallel no-wait")
else:
    winner = max(best.items(), key=lambda kv: (kv[1], kv[0][1] == "no-wait"))
    open(dest, "w").write(f"{winner[0][0]} {winner[0][1]}\n")
    print("strongest", winner, "by", best)
PY
fi

strongest() {
  if [[ -f "$OUT/strongest-2pc.txt" ]]; then
    cat "$OUT/strongest-2pc.txt"
  else
    echo "parallel no-wait"
  fi
}

# C3 main comparison. Cross 50 reuses C1/C2 seed-1 sweeps when the label matches;
# this phase runs cross 0 and 100, then repeats each knee for seeds 2 and 3.
if [[ "${PHASE:-all}" == "all" || "${PHASE}" == "c3" ]]; then
  read -r STRONG_PREP STRONG_POL <<<"$(strongest)"
  for cross in 0 50 100; do
    for payer in zipf uniform; do
      for esc in off on; do
        reset_defaults
        PAYER="$payer" CROSS_SHARD_PCT="$cross" ESCROW="$esc" MODE=sequencer WAIT_MODE=account WAIT_STATS=on
        sweep "phase-c c3 calvin wait-account escrow-${esc} $(payer_tag) cross${cross}"
      done
      for esc in off on; do
        reset_defaults
        PAYER="$payer" CROSS_SHARD_PCT="$cross" MODE=2pc TWOPC_PREPARE="$STRONG_PREP" TWOPC_POLICY="$STRONG_POL" TWOPC_ESCROW="$esc"
        sweep "phase-c c3 2pc ${STRONG_PREP} ${STRONG_POL} escrow-${esc} $(payer_tag) cross${cross}"
      done
    done
  done
  python3 - "$SUMMARY" "$OUT/knees.json" <<'PY'
import json, sys
summary, dest = sys.argv[1], sys.argv[2]
knees = {}
for line in open(summary):
    if not line.strip():
        continue
    row = json.loads(line)
    label = row.get("label") or ""
    if not label.startswith("phase-c c3 ") or not label.endswith(tuple(str(r) for r in (1000,2000,4000,6000,8000,12000,16000,20000,30000,40000))):
        continue
    if row.get("seed") not in (1, None) and row.get("seed") != 1:
        continue
    status = row.get("status") or ""
    drain = float(row.get("drain_seconds") or 0)
    p99 = int(row.get("p99_micros") or 0)
    success = float(row.get("success_rate") or 0)
    sustained = status == "drained" and drain < 1 and p99 < 100_000 and success >= 0.99
    prefix = label.rsplit(" ", 1)[0]
    rate = int(float(row.get("rate") or 0))
    cur = knees.get(prefix)
    if sustained:
        if cur is None or rate > cur["rate"]:
            knees[prefix] = {"rate": rate, "sustained": True}
    elif cur is None:
        knees[prefix] = {"rate": rate, "sustained": False}
json.dump(knees, open(dest, "w"), indent=2)
print("knees", len(knees))
PY
  # Repeat each knee for seeds 2 and 3. Seed 1 is the sweep point itself.
  while IFS=$'\t' read -r prefix rate; do
    [[ -z "$prefix" ]] && continue
    for seed in 2 3; do
      reset_defaults
      SEED="$seed" RATE="$rate"
      # Recover the series settings from the prefix.
      if [[ "$prefix" == *"calvin"* ]]; then
        MODE=sequencer WAIT_MODE=account WAIT_STATS=on
        [[ "$prefix" == *"escrow-on"* ]] && ESCROW=on || ESCROW=off
      else
        MODE=2pc TWOPC_PREPARE="$STRONG_PREP" TWOPC_POLICY="$STRONG_POL"
        [[ "$prefix" == *"escrow-on"* ]] && TWOPC_ESCROW=on || TWOPC_ESCROW=off
      fi
      [[ "$prefix" == *"uniform"* ]] && PAYER=uniform || PAYER=zipf
      if [[ "$prefix" == *"cross0"* ]]; then CROSS_SHARD_PCT=0
      elif [[ "$prefix" == *"cross100"* ]]; then CROSS_SHARD_PCT=100
      else CROSS_SHARD_PCT=50
      fi
      run_point "$prefix seed${seed} ${rate}"
    done
  done < <(python3 - "$OUT/knees.json" <<'PY'
import json, sys
knees = json.load(open(sys.argv[1]))
for prefix, info in sorted(knees.items()):
    print(f"{prefix}\t{info['rate']}")
PY
)
fi

# C4 controls at Zipf 1.2, 50% cross-shard.
if [[ "${PHASE:-all}" == "all" || "${PHASE}" == "c4" ]]; then
  read -r STRONG_PREP STRONG_POL <<<"$(strongest)"
  for fsync in off; do
    for esc in off on; do
      reset_defaults
      FSYNC=off PAYER=zipf MODE=sequencer WAIT_MODE=account WAIT_STATS=on ESCROW="$esc"
      sweep "phase-c c4 calvin wait-account escrow-${esc} zipf1.2 cross50 fsync-off"
      reset_defaults
      FSYNC=off PAYER=zipf MODE=2pc TWOPC_PREPARE="$STRONG_PREP" TWOPC_POLICY="$STRONG_POL" TWOPC_ESCROW="$esc"
      sweep "phase-c c4 2pc ${STRONG_PREP} ${STRONG_POL} escrow-${esc} zipf1.2 cross50 fsync-off"
    done
  done
  for esc in off on; do
    reset_defaults
    INJECT_DELAY=0 PAYER=zipf MODE=sequencer WAIT_MODE=account WAIT_STATS=on ESCROW="$esc"
    sweep "phase-c c4 calvin wait-account escrow-${esc} zipf1.2 cross50 delay0"
    reset_defaults
    INJECT_DELAY=0 PAYER=zipf MODE=2pc TWOPC_PREPARE="$STRONG_PREP" TWOPC_POLICY="$STRONG_POL" TWOPC_ESCROW="$esc"
    sweep "phase-c c4 2pc ${STRONG_PREP} ${STRONG_POL} escrow-${esc} zipf1.2 cross50 delay0"
  done
  for esc in off on; do
    reset_defaults
    RATE=2000 PAYER=zipf MODE=sequencer WAIT_MODE=account WAIT_STATS=on ESCROW="$esc"
    run_point "phase-c c4 calvin wait-account escrow-${esc} zipf1.2 cross50 2k"
    reset_defaults
    RATE=2000 PAYER=zipf MODE=2pc TWOPC_PREPARE="$STRONG_PREP" TWOPC_POLICY="$STRONG_POL" TWOPC_ESCROW="$esc"
    run_point "phase-c c4 2pc ${STRONG_PREP} ${STRONG_POL} escrow-${esc} zipf1.2 cross50 2k"
  done
fi

# C5 E2 below every C3 knee.
if [[ "${PHASE:-all}" == "all" || "${PHASE}" == "c5" ]]; then
  rate="$(python3 - "$OUT/knees.json" <<'PY'
import json, sys
knees = json.load(open(sys.argv[1]))
rates = [info["rate"] for info in knees.values() if info.get("sustained")]
if not rates:
    print(500)
else:
    knee = min(rates)
    choices = [r for r in (500, 1000, 2000, 4000, 6000, 8000, 12000, 16000, 20000, 30000) if r < knee]
    print(choices[-1] if choices else 500)
PY
)"
  echo "C5 rate $rate"
  for esc in static static-periodic on; do
    for seed in 1 2 3; do
      reset_defaults
      SEED="$seed" RATE="$rate" PAYER=zipf MODE=sequencer WAIT_MODE=account WAIT_STATS=on ESCROW="$esc"
      run_point "phase-c c5 ${esc} zipf1.2 cross50 ${rate} seed${seed}"
    done
  done
fi

echo "PHASE C DONE out=$OUT"
