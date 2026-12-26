#!/usr/bin/env python3
"""Summarize one E4 or Calvin-only fault run from its result JSON and logs."""
import json
import os
import sys


def load(path):
    with open(path) as f:
        return json.load(f)


def recovery_seconds(timeline, kill_offset_ms, offered):
    if not timeline or offered <= 0:
        return None
    need = 0.9 * offered * 0.1
    seen_drop = False
    for b in timeline:
        if b["offset_ms"] + 100 <= kill_offset_ms:
            continue
        ok = b.get("ok") or 0
        if ok < need:
            seen_drop = True
            continue
        if seen_drop and ok >= need:
            return (b["offset_ms"] - kill_offset_ms) / 1000.0
    return None


def p99_after_kill(timeline, kill_offset_ms, window_ms=10000):
    vals = []
    for b in timeline:
        start = b["offset_ms"]
        if start + 100 <= kill_offset_ms:
            continue
        if start >= kill_offset_ms + window_ms:
            break
        if b.get("p99_micros"):
            vals.append(b["p99_micros"])
    return max(vals) if vals else None


def election_seconds(log_dir, kill_ns):
    best = None
    if not os.path.isdir(log_dir):
        return None
    for name in os.listdir(log_dir):
        if not name.startswith("sequencer-") or not name.endswith(".log") or name.endswith(".raft.log"):
            continue
        with open(os.path.join(log_dir, name)) as f:
            for line in f:
                if "became leader" not in line or "unix_nano=" not in line:
                    continue
                try:
                    ns = int(line.rsplit("unix_nano=", 1)[1].strip())
                except ValueError:
                    continue
                if ns >= kill_ns:
                    dt = (ns - kill_ns) / 1e9
                    if best is None or dt < best:
                        best = dt
    return best


def hold_totals(log_dir):
    max_us = 0
    total_us = 0
    if not os.path.isdir(log_dir):
        return None, None
    found = False
    for name in os.listdir(log_dir):
        if not name.endswith(".holds.json"):
            continue
        found = True
        rec = load(os.path.join(log_dir, name))
        max_us = max(max_us, int(rec.get("max_hold_us") or 0))
        total_us += int(rec.get("total_hold_us") or 0)
    if not found:
        return None, None
    return max_us, total_us


def main():
    result_path = sys.argv[1]
    rec = load(result_path)
    ts = rec["timestamp"]
    results_dir = os.path.dirname(result_path)
    log_dir = os.path.join(results_dir, ts + ".logs")
    fault_path = os.path.join(log_dir, "fault.log")
    start_path = os.path.join(log_dir, "loadgen-start.ns")
    kill_ns = None
    kill_offset_ms = None
    if os.path.exists(fault_path) and os.path.exists(start_path):
        start_ns = int(open(start_path).read().strip())
        for line in open(fault_path):
            if "unix_nano=" in line and (
                line.startswith("fault kill") or "stop-seq-leader" in line
            ):
                kill_ns = int(line.rsplit("unix_nano=", 1)[1].strip())
                started = rec.get("metrics", {}).get("started_unix_nano") or start_ns
                kill_offset_ms = (kill_ns - started) / 1e6
                break
    metrics = rec.get("metrics") or {}
    timeline = metrics.get("timeline") or []
    offered = (rec.get("config") or {}).get("rate_per_sec") or 0
    checker = rec.get("checker") or {}
    max_hold, total_hold = hold_totals(log_dir)
    out = {
        "label": rec.get("label"),
        "timestamp": ts,
        "mode": (rec.get("config") or {}).get("mode"),
        "rate": offered,
        "seed": (rec.get("config") or {}).get("seed"),
        "status": metrics.get("status"),
        "throughput_ok_per_sec": metrics.get("throughput_ok_per_sec"),
        "success_rate": metrics.get("success_rate"),
        "retries": metrics.get("retries"),
        "unknown_outcomes": metrics.get("unknown_outcomes"),
        "rejections": metrics.get("rejections_by_reason"),
        "p99_micros": metrics.get("p99_micros"),
        "p99_first_10s_after_kill_micros": p99_after_kill(timeline, kill_offset_ms or 0),
        "recovery_seconds": recovery_seconds(timeline, kill_offset_ms or 0, offered),
        "election_seconds": election_seconds(log_dir, kill_ns) if kill_ns else None,
        "max_hold_us": max_hold,
        "total_hold_us": total_hold,
        "checker_pass": checker.get("pass"),
        "invariants": checker.get("invariants"),
        "cpu_seconds": metrics.get("cpu_seconds"),
        "timeline": timeline,
        "power": rec.get("power"),
    }
    json.dump(out, sys.stdout, indent=2)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
