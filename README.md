# deterministic-payments-ledger

Day 1: a sharded in-memory payments ledger in Go with gRPC, an open-loop load generator (Zipf or uniform hot payers), and an invariant checker. Same-shard transfers only.

## Build

```bash
go build ./...
go test ./...
```

Binaries:

```bash
go build -o bin/shard ./cmd/shard
go build -o bin/loadgen ./cmd/loadgen
go build -o bin/check ./cmd/check
```

## Run a benchmark (4 shards, load, check)

```bash
./bench/run.sh
```

Environment overrides (examples):

```bash
DURATION=30s RATE=200 PAYER=zipf ZIPF_S=1.2 LABEL="day1 baseline" SEED=1 ./bench/run.sh
```

Results land in `bench/results/<timestamp>.json` and append a row to `bench/results/index.csv`.

**Throughput** in result JSON and `index.csv` is **successful transfers per second within the scheduled load window** (`ok / duration`), not including the post-window drain. **`drain_seconds`** is how long after the scheduling window ends until every in-flight request finished or timed out.

## Manual smoke test

Terminal 1 — shard 0 of 1:

```bash
go run ./cmd/shard -shard-id 0 -num-shards 1 -addr 127.0.0.1:50051
```

Terminal 2 — load then check:

```bash
go run ./cmd/loadgen -addrs 127.0.0.1:50051 -duration 5s -rate 50 -payer uniform
go run ./cmd/check -addrs 127.0.0.1:50051
```

## Layout

| Path | Role |
|------|------|
| `cmd/shard` | Shard server |
| `cmd/loadgen` | Open-loop load generator |
| `cmd/check` | I1/I2 invariant checker |
| `internal/exec` | Pure `Apply` and single executor loop |
| `internal/shardmap` | FNV account → shard mapping |
| `bench/run.sh` | Local 4-shard benchmark driver |

See `BUGLOG.md` for incident notes.