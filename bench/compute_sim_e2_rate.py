#!/usr/bin/env python3
"""Pick E2 rate below every sim-1ms sweep series knee (see bench/sim_fsync.sh)."""
import json
import re
import sys

choices = [500, 1000, 2000, 4000, 6000, 8000, 12000, 16000, 20000, 30000, 40000]


def main() -> None:
    path = sys.argv[1]
    by_series: dict[str, tuple[int, bool]] = {}
    for line in open(path):
        if not line.strip():
            continue
        r = json.loads(line)
        if r.get("fsync_sim_latency") != "1ms" or not str(r.get("label", "")).startswith(
            "sim 1ms seed"
        ):
            continue
        m = re.match(r"sim 1ms seed\d+ (.+) cross50 \d+$", r["label"])
        if not m:
            continue
        series = m.group(1)
        ok = (
            r.get("status") == "drained"
            and float(r.get("drain_seconds") or 0) < 1
            and int(r.get("p99_micros") or 0) < 100_000
            and float(r.get("success_rate") or 0) >= 0.99
        )
        rate = int(r["rate"])
        prev = by_series.get(series)
        if prev is None or rate > prev[0]:
            by_series[series] = (rate, ok)

    highest_fail = None
    for _series, (rate, ok) in by_series.items():
        if not ok:
            if highest_fail is None or rate < highest_fail:
                highest_fail = rate
    knee = highest_fail
    if knee is None:
        knee = min((rate for rate, ok in by_series.values() if ok), default=1000)
    below = [c for c in choices if c < knee]
    print(below[-1] if below else 500)


if __name__ == "__main__":
    main()