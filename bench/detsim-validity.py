#!/usr/bin/env python3
"""Label a verification run invalid when an outside process stays busy.

A run is invalid if any process outside the cluster and load generators
exceeds 30% CPU for more than 500 ms during the load phase. Cluster
processes are shard, sequencer, and coordinator. Load generators are
loadgen. The load phase is StartedUnixNano through duration plus drain.
"""
import json
import os
import sys

CPU_LIMIT = 30.0
HOLD_SEC = 0.500
CLUSTER = {"shard", "sequencer", "coordinator", "loadgen"}


def basename(comm):
    name = os.path.basename(comm.strip())
    if name.startswith("(") and name.endswith(")"):
        name = name[1:-1]
    return name


def parse_samples(path):
    samples = []
    ts = None
    rows = []
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                if ts is not None:
                    samples.append((ts, rows))
                ts = None
                rows = []
                continue
            if ts is None:
                ts = float(line)
                rows = []
                continue
            parts = line.split(None, 2)
            if len(parts) < 3:
                continue
            rows.append((float(parts[0]), parts[1], parts[2]))
    if ts is not None:
        samples.append((ts, rows))
    return samples


def load_window(result_path):
    rec = json.load(open(result_path))
    m = rec["metrics"]
    cfg = rec.get("config") or {}
    start = float(m["started_unix_nano"]) / 1e9
    duration = float(cfg.get("duration_sec") or 15)
    drain = float(m.get("drain_seconds") or 0)
    return start, start + duration + drain


def offenders(samples, start, end):
    # Track contiguous stretches per pid. A stretch is invalid when the
    # last sample time minus the first is more than 500 ms.
    active = {}
    found = []
    seen = set()

    def close_missing(live_pids, now):
        for pid in list(active):
            if pid not in live_pids:
                first, last, comm, peak = active.pop(pid)
                if last - first > HOLD_SEC:
                    key = (pid, comm, round(first, 3), round(last, 3))
                    if key not in seen:
                        seen.add(key)
                        found.append({
                            "pid": pid,
                            "comm": comm,
                            "peak_cpu": peak,
                            "held_ms": int(round((last - first) * 1000)),
                            "start": first,
                            "end": last,
                        })

    for ts, rows in samples:
        if ts < start or ts > end:
            close_missing(set(), ts)
            continue
        live = set()
        for cpu, pid, comm in rows:
            name = basename(comm)
            if name in CLUSTER:
                continue
            if cpu <= CPU_LIMIT:
                continue
            live.add(pid)
            if pid in active:
                first, _, _, peak = active[pid]
                active[pid] = (first, ts, comm, max(peak, cpu))
            else:
                active[pid] = (ts, ts, comm, cpu)
        close_missing(live, ts)
    close_missing(set(), end)
    found.sort(key=lambda r: (-r["held_ms"], -r["peak_cpu"], r["comm"]))
    return found


def main():
    if len(sys.argv) != 4:
        print("usage: detsim-validity.py cpu-sample.txt result.json out.json", file=sys.stderr)
        sys.exit(2)
    cpu_path, result_path, out_path = sys.argv[1:]
    start, end = load_window(result_path)
    samples = parse_samples(cpu_path)
    bad = offenders(samples, start, end)
    report = {
        "valid": not bad,
        "load_start": start,
        "load_end": end,
        "cpu_limit": CPU_LIMIT,
        "hold_ms": int(HOLD_SEC * 1000),
        "offenders": bad,
    }
    with open(out_path, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    if bad:
        top = bad[0]
        print(
            f"invalid offender={top['comm']} pid={top['pid']} "
            f"peak={top['peak_cpu']:.1f} held_ms={top['held_ms']}"
        )
        sys.exit(1)
    print("valid")
    sys.exit(0)


if __name__ == "__main__":
    main()
