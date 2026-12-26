#!/usr/bin/env python3
"""Rebuild bench/results/index.csv from committed result JSON files."""
import csv
import glob
import json
import os

RESULTS = os.path.join(os.path.dirname(__file__), "results")


def escrow_stats(r: dict):
    return (r.get("checker") or {}).get("escrow")


def false_rejection_rate(r: dict) -> str:
    e = escrow_stats(r)
    return "" if e is None else f"{e.get('false_rejection_rate', 0):.6f}"


def rebalances_per_sec(r: dict) -> str:
    e = escrow_stats(r)
    secs = r.get("config", {}).get("duration_sec", 0)
    if e is None or not secs:
        return ""
    return f"{e.get('rebalances', 0) / secs:.2f}"


def main() -> None:
    paths = sorted(glob.glob(os.path.join(RESULTS, "*.json")))
    rows = []
    for path in paths:
        with open(path, encoding="utf-8") as f:
            r = json.load(f)
        if "metrics" not in r or "config" not in r:
            continue
        m, c = r["metrics"], r["config"]
        skew = c.get("payer_mode", "")
        if skew == "zipf":
            skew = f"zipf:{c.get('zipf_s', '')}"
        checker = "FAIL"
        if r.get("checker") and r["checker"].get("pass"):
            checker = "PASS"
        rows.append(
            [
                r.get("timestamp", ""),
                r.get("git", {}).get("commit", ""),
                r.get("label", ""),
                str(c.get("num_shards", "")),
                str(c.get("rate_per_sec", "")),
                skew,
                f"{m.get('throughput_ok_per_sec', 0):.4f}",
                f"{m.get('drain_seconds', 0):.2f}",
                str(m.get("p50_micros", 0)),
                str(m.get("p99_micros", 0)),
                str(m.get("p999_micros", 0)),
                checker,
                c.get("mode") or "direct",
                str(c.get("cross_shard_pct", 0)),
                str(c.get("epoch_ms", "")),
                c.get("inject_delay", ""),
                m.get("status", ""),
                str(m.get("in_flight", 0)),
                c.get("escrow") or "off",
                str(c.get("hot_accounts", 0)),
                str(m.get("retries", 0)),
                str(m.get("duplicates_detected", 0)),
                str(m.get("unknown_outcomes", 0)),
                false_rejection_rate(r),
                rebalances_per_sec(r),
                c.get("hot_placement", ""),
                c.get("twopc_prepare", ""),
                c.get("twopc_policy", ""),
                c.get("fsync", ""),
                c.get("twopc_escrow", ""),
                c.get("wait_mode", ""),
                (r.get("power") or {}).get("source", ""),
                c.get("fsync_sim_latency", ""),
            ]
        )
    out = os.path.join(RESULTS, "index.csv")
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "timestamp",
                "commit",
                "label",
                "shards",
                "rate",
                "skew",
                "throughput",
                "drain_seconds",
                "p50_micros",
                "p99_micros",
                "p999_micros",
                "checker",
                "mode",
                "cross_shard_pct",
                "epoch_ms",
                "inject_delay",
                "status",
                "in_flight",
                "escrow",
                "hot_accounts",
                "retries",
                "duplicates",
                "unknown",
                "false_rejection_rate",
                "rebalances_per_sec",
                "hot_placement",
                "twopc_prepare",
                "twopc_policy",
                "fsync",
                "twopc_escrow",
                "wait_mode",
                "power_source",
                "fsync_sim_latency",
            ]
        )
        w.writerows(rows)
    print(f"wrote {len(rows)} rows to {out}")


if __name__ == "__main__":
    main()