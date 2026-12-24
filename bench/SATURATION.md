# What saturates at ~180k scheduled tps (day 1)

## Metrics definitions

- **`throughput_ok_per_sec`** (JSON / `index.csv`): successful transfers divided by the **scheduled window** only (`-duration`), not total wall clock.
- **`drain_seconds`**: time after the scheduling window until all in-flight RPCs completed or hit their per-request timeout.

Open-loop load can keep accepting work for `duration` while millions of requests drain afterward; always read throughput and drain together.

Investigation tooling: `./bench/investigate_180k.sh` (CPU samples + shard-0 pprof).
Shard pprof: `bin/shard -pprof 127.0.0.1:6070 ...` (localhost only; off by default).

## Verdict

At **180k scheduled transfers/s** (15s open-loop, Zipf s=1.2), neither side sustains the target. The limiting factors are:

1. **Load generator (primary)** — one `loadgen` process peaks at **~610% CPU** (~6 cores) spawning a goroutine per scheduled RPC and driving four gRPC clients. Effective **ok throughput ~35k/s** on the wall clock for a 15s schedule (~1.18M RPCs), with p99 latency in the **tens of seconds**.
2. **Hottest shard (secondary)** — Zipf-skewed payers concentrate on **shard 0** (~**400–440% CPU**); other shards stay much lower (~15–50%).
3. **Ledger `Apply` is not the bottleneck** — shard-0 CPU profile during load: `submit` → `Transfer` → **`Apply` ≈ 0.9% cumulative**; **gRPC `handleStream` / `serveStreams` ≈ 36%**; decode/recv path ≈10%; remainder largely **runtime GC + scheduler** under massive per-request allocation.

**Interview line:** “The single-threaded executor and `Apply` weren’t the cap; per-request gRPC/protobuf and client-side open-loop fan-out were.”

## CPU samples (fresh single loadgen, 180k × 15s)

| Process        | Peak CPU |
|----------------|----------|
| loadgen        | **610%** |
| shard (hottest)| **394%** |
| other shards   | 13–28%   |

## Shard-0 pprof (`shard0-cpu.pprof`, 12s during single-generator 180k)

Cumulative hotspots (not flat):

- `grpc.(*Server).serveStreams` / `handleStream` — ~36%
- `grpc.(*Server).processRPC`, `parser.recvMsg`, transport read/decompress — ~10–14%
- `_Ledger_Transfer_Handler` → `shard.(*Server).Transfer` → **`submit` — ~0.9%** (Apply below that)

## Dual loadgen (2 × 90k)

Intent: split client CPU so the ledger sees a fair **180k** offer.

- Each generator still peaks at **~400% CPU** (two processes).
- Run **immediately after** a single-generator hammer without restarting shards showed **huge `rpc_error` counts** (misleading).
- Use **fresh shards** between experiments; drain time at these rates is minutes — compare CPU in the **first ~18s** of scheduling (what `investigate_180k.sh` does).

## Sustainable reference (150k × 15s)

- Completes ~**150k responses/s** aggregate (completion ratio ~100%).
- Shard profile: **gRPC transport** (`loopyWriter`, `rawsyscalln`, `kevent`), **scheduler**, not `Apply`.

## Reproduce

```bash
go build -o bin/shard ./cmd/shard
go build -o bin/loadgen ./cmd/loadgen
DURATION=15s RATE=180000 ./bench/investigate_180k.sh

# pprof UI
go tool pprof -http=:0 bench/results/saturation-*/shard0-cpu.pprof
```

Artifacts:

- `bench/results/saturation-20261222T004120Z/`: the run described above (fresh shards).
- `bench/results/saturation-20261222T004039Z/`: first `investigate_180k.sh` attempt, run without fresh shards; every RPC failed (BUG-002).
- `bench/results/saturation-150k-baseline-20261222T004314Z/shard0.pprof`: shard-0 profile for the 150k reference above.

`bench/find_ceiling.sh` produced the `day1 sweep <rate>` rows in `index.csv`: it steps the rate up until completions fall below 95% of the scheduled rate.