#!/usr/bin/env python3
"""Sample processes above 10% CPU every 100 ms until the parent stops us.

Used by every Stage verification run. Pair with GODEBUG=gctrace=1.
"""
import subprocess
import sys
import time

out = sys.argv[1]
with open(out, "w") as f:
    while True:
        now = time.time()
        try:
            raw = subprocess.check_output(
                ["ps", "-axo", "pcpu=,pid=,comm="], text=True, stderr=subprocess.DEVNULL
            )
        except subprocess.CalledProcessError:
            raw = ""
        rows = []
        for line in raw.splitlines():
            parts = line.split(None, 2)
            if len(parts) < 3:
                continue
            try:
                cpu = float(parts[0])
            except ValueError:
                continue
            if cpu > 10:
                rows.append(f"{cpu:.1f} {parts[1]} {parts[2]}")
        f.write(f"{now:.3f}\n")
        for row in rows:
            f.write(row + "\n")
        f.write("\n")
        f.flush()
        time.sleep(0.1)
