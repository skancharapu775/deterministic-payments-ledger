#!/usr/bin/env python3
"""Summarize sim-fsync points.jsonl for REPORT.md and README headlines."""
import json
import re
import sys
from collections import defaultdict

def sustained(r):
    return (
        r.get("status") == "drained"
        and float(r.get("drain_seconds") or 0) < 1
        and int(r.get("p99_micros") or 0) < 100_000
        and float(r.get("success_rate") or 0) >= 0.99
    )


def series_key(label):
    m = re.match(r"(sim \d+ms seed\d+ .+) cross50 \d+$", label)
    return m.group(1) if m else label.rsplit(" ", 1)[0]


def max_all_seeds(rows, match_fn):
    by_seed = defaultdict(list)
    for r in rows:
        if not match_fn(r):
            continue
        by_seed[int(r["seed"])].append(r)
    if not all(s in by_seed for s in (1, 2, 3)):
        return 0, {s: max((int(x["rate"]) for x in by_seed.get(s, []) if sustained(x)), default=0) for s in by_seed}
    best = 10**9
    detail = {}
    for seed in (1, 2, 3):
        pts = sorted(by_seed[seed], key=lambda x: int(x["rate"]))
        high = 0
        for p in pts:
            if sustained(p):
                high = int(p["rate"])
            else:
                break
        detail[seed] = high
        best = min(best, high)
    return best, detail


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "points.jsonl"
    rows = [json.loads(l) for l in open(path) if l.strip()]

    for lat in ("1ms", "3ms"):
        sub = [r for r in rows if r.get("fsync_sim_latency") == lat]
        print(f"\n=== sim {lat} ===")
        calvin_off, d1 = max_all_seeds(
            sub,
            lambda r: "calvin wait-account" in r["label"] and "escrow-off" in r["label"] and "zipf" in r["label"],
        )
        calvin_on, d2 = max_all_seeds(
            sub,
            lambda r: "calvin wait-account" in r["label"] and "escrow-on" in r["label"] and "zipf" in r["label"],
        )
        print(f"Calvin wait-account escrow-off zipf all-seeds: {calvin_off} {d1}")
        print(f"Calvin wait-account escrow-on zipf all-seeds: {calvin_on} {d2}")

        twopc = {}
        for policy in ("no-wait", "wait-die"):
            for esc in ("off", "on"):
                key = f"2pc {policy} escrow-{esc}"
                rate, det = max_all_seeds(
                    sub,
                    lambda r, p=policy, e=esc: f"2pc {p}" in r["label"]
                    and f"escrow-{e}" in r["label"]
                    and "zipf" in r["label"],
                )
                twopc[key] = (rate, det)
        best_name = max(twopc, key=lambda k: twopc[k][0])
        print(f"Strongest 2PC zipf (by all-seed high): {best_name} => {twopc[best_name]}")

    # E2 false rejections
    e2 = [r for r in rows if " sim 1ms e2 " in r["label"] or r["label"].startswith("sim 1ms e2 ")]
    if e2:
        print("\n=== E2 false rejection (sim 1ms) ===")
        for esc in ("static", "static-periodic", "on"):
            vals = [
                r.get("false_rejection_rate")
                for r in e2
                if f" e2 {esc} " in r["label"] and sustained(r)
            ]
            vals = [v for v in vals if v is not None]
            if vals:
                print(f"  {esc}: {vals} mean={sum(vals)/len(vals):.6f}")


if __name__ == "__main__":
    main()