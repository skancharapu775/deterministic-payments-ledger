#!/usr/bin/env python3
"""Append missing sim-fsync result JSON rows into points.jsonl (never overwrites)."""
import glob
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUMMARY = os.path.join(
    ROOT,
    "bench/results",
    sys.argv[1] if len(sys.argv) > 1 else "sim-fsync-20261226T013259Z",
    "points.jsonl",
)

known = set()
if os.path.exists(SUMMARY):
    for line in open(SUMMARY):
        if line.strip():
            known.add(json.loads(line)["label"])

added = 0
for path in sorted(glob.glob(os.path.join(ROOT, "bench/results/202612*.json"))):
    if path.endswith(".checker.json"):
        continue
    try:
        rec = json.load(open(path))
    except json.JSONDecodeError:
        continue
    label = rec.get("label") or ""
    if not label.startswith("sim ") or " cross50 " not in label:
        continue
    if label in known:
        continue
    m = rec.get("metrics") or {}
    if m.get("status", "").startswith("aborted"):
        continue
    c = rec.get("config") or {}
    ts = rec["timestamp"]
    chk = os.path.join(ROOT, f"bench/results/{ts}.checker.json")
    false_rate = None
    if os.path.exists(chk):
        false_rate = (json.load(open(chk)).get("escrow") or {}).get("false_rejection_rate")
    dur = float(c.get("duration_sec") or 0)
    drain = float(m.get("drain_seconds") or 0)
    row = {
        "label": label,
        "timestamp": ts,
        "commit": rec.get("git", {}).get("commit"),
        "power": rec.get("power"),
        "protocol": c.get("protocol") or c.get("mode"),
        "policy": c.get("twopc_policy"),
        "prepare": c.get("twopc_prepare"),
        "wait_mode": c.get("wait_mode"),
        "escrow": c.get("escrow"),
        "twopc_escrow": c.get("twopc_escrow"),
        "fsync": c.get("fsync"),
        "fsync_sim_latency": c.get("fsync_sim_latency"),
        "seed": c.get("seed"),
        "rate": c.get("rate_per_sec"),
        "payer": c.get("payer_mode"),
        "cross_shard_pct": c.get("cross_shard_pct"),
        "status": m.get("status"),
        "window_ok_per_sec": m.get("throughput_ok_per_sec"),
        "wall_ok_per_sec": (m.get("ok") or 0) / (dur + drain) if dur + drain else None,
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
    with open(SUMMARY, "a") as f:
        f.write(json.dumps(row) + "\n")
    known.add(label)
    added += 1
    print("added", label, ts)
print(f"done added={added} total={len(known)}")