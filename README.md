# deterministic-payments-ledger

A sharded in-memory payments ledger in Go. Milestone 1 is same-shard transfers. Milestone 2 adds cross-shard transfers two ways: a Calvin-style sequencer with deterministic shard execution, and a two-phase commit (2PC) baseline. Both modes share one open-loop load generator and checker.

Money is `int64` cents. Each shard has one executor. `Apply`, debit, and credit are pure: no clock, no randomness, no map-order dependence. Account `id` lives on shard `fnv64a(id) % numShards`.

## Build

```bash
go build ./...
go test ./...
```

Binaries:

```bash
go build -o bin/shard ./cmd/shard
go build -o bin/sequencer ./cmd/sequencer
go build -o bin/coordinator ./cmd/coordinator
go build -o bin/loadgen ./cmd/loadgen
go build -o bin/check ./cmd/check
```

## Modes

`--mode=direct` is the milestone 1 path: the load generator sends each same-shard transfer to the payer's shard.

`--mode=sequencer` sends every transfer to the sequencer. The sequencer batches payments into epochs, appends each epoch to a log, and streams the epoch to every shard. Shards apply epochs in number order. Cross-shard decisions are buffered per destination shard and sent as one `ExchangeChecks` batch. Before a shard waits for an incoming decision, and again at the end of each epoch, it flushes every buffered outgoing decision.

`--mode=2pc` sends every transfer to a coordinator. Same-shard transfers take one hop to that shard. Cross-shard transfers prepare both accounts in account-ID order, then commit or abort both. Coordinator crash recovery is out of scope for this milestone.

`--cross-shard-pct` (0-100) is the percent of transfers whose payee is on a different shard from the payer. The payer is still chosen by Zipf or uniform.

`--inject-delay` sleeps on the client before each outbound RPC (load generator, sequencer to shards, shard to shard, coordinator to shards). Default 0. macOS has no `tc netem`, so this stands in for network delay. The sleep is once per unary RPC and once when a stream starts, not once per stream message. The value is recorded in the result JSON.

## Run a benchmark

Direct mode (milestone 1):

```bash
MODE=direct DURATION=30s RATE=200 PAYER=zipf ZIPF_S=1.2 LABEL="day1 baseline" SEED=1 ./bench/run.sh
```

Sequencer mode:

```bash
MODE=sequencer CROSS_SHARD_PCT=50 EPOCH_MS=5 INJECT_DELAY=0 \
  DURATION=30s RATE=20000 PAYER=zipf ZIPF_S=1.2 SEED=1 \
  LABEL="cross-shard-sequencer seq 50pct d0" ./bench/run.sh
```

2PC mode (two coordinators by default):

```bash
MODE=2pc CROSS_SHARD_PCT=50 INJECT_DELAY=500us COORDINATORS=2 \
  DURATION=30s RATE=20000 PAYER=zipf ZIPF_S=1.2 SEED=1 \
  LABEL="cross-shard-sequencer 2pc 50pct d500" ./bench/run.sh
```

Cross-shard sweep for both modes:

```bash
./bench/cross_shard_sweep.sh
```

Rate sweep at 50% cross-shard with 500us delay (labels `cross-shard-sequencer ratesweep <seq|2pc> 50pct d500 <N>k`):

```bash
for mode in sequencer 2pc; do
  short=$([[ $mode == sequencer ]] && echo seq || echo 2pc)
  for rate in 2000 5000 10000 20000; do
    MODE=$mode CROSS_SHARD_PCT=50 INJECT_DELAY=500us DURATION=15s RATE=$rate \
      LABEL="cross-shard-sequencer ratesweep $short 50pct d500 $((rate/1000))k" ./bench/run.sh
  done
done
```

`bench/run.sh` starts fresh processes, health-checks them, runs load, waits for the checker to settle, saves results, and cleans up.

Results land in `bench/results/<timestamp>.json` and append a row to `bench/results/index.csv`. Each JSON file includes both latency histograms, checker output, git commit and dirty flag, full config (`mode`, `cross_shard_pct`, `epoch_ms`, `inject_delay`, seed, rates), machine info, and `--label`.

**Throughput** is successful transfers per second within the scheduled load window (`ok / duration`), not including drain. **`drain_seconds`** is wall time after the scheduling window until every in-flight request finished, timed out, or the drain bound was hit.

**Latency** `p50` / `p99` / `p99.9` cover every response: ok, rejected, and `rpc_error`. The result JSON also stores ok-only percentiles (`ok_p50_micros`, `ok_p99_micros`, `ok_p999_micros`). Latency is measured from each request's scheduled send time. The histogram tops out at 60s, so a p99 of about 60s means "at least 60s".

### Bounded drain and saturated runs

`MAX_DRAIN` (loadgen `--max-drain`, default `60s`) bounds how long the load generator waits for in-flight requests after the load window. If requests are still outstanding at that point, the load generator cancels them, counts each one in the all-response histogram at its age at the cutoff (a lower bound), and records the run as `"status": "saturated: did not drain"` with `"in_flight"` set to the number still outstanding. Both fields are also columns in `index.csv`; `drained` runs have `in_flight` 0. A saturated run means the offered rate is above what the mode sustains at that configuration, so its throughput and latency describe overload, not capacity.

When the load generator exits, `bench/run.sh` sends SIGTERM to the sequencer or coordinators, waits up to `STOP_GRACE_SEC` (30s) and kills anything left, then runs the checker against the shards, which keep their state. It retries the checker for up to `CHECK_SETTLE_SEC` (60s) while shards finish applying epochs they already received.

In 2PC mode a canceled client request is not processed further. The coordinator aborts both sides and releases locks if the client gives up before both prepares succeed, and a shard refuses a Prepare whose context is already canceled. Once both prepares have succeeded, the coordinator always finishes both commits so money is never half-moved.

### Milestone 2 findings (Apple M5, 4 shards, Zipf 1.2, seed 1)

- **Sequencer** sustains 20k/s at every cross-shard percentage with zero rejections and the checker (including I3 replay) passing. With 500us delay, p50 stays under 10ms up to 50% cross-shard and rises to 0.75s at 75% and 3.3s at 100% (drain 7s), because more payees wait on a delayed decision from another shard.
- **2PC** keeps up at 20k/s only while cross-shard traffic is low (0% and 25% at delay 0, 0% at 500us). From 25% cross-shard with 500us delay and from 50% at delay 0, hot-account locks serialize the load and the backlog grows without bound (BUG-012).
- **Rate sweep, 50% cross-shard, 500us delay, 15s per run.** The sequencer drained in about 0.01s at 2k, 5k, 10k and 20k/s, so it sustains at least 20k/s, the highest rate tested. 2PC drained instantly at 2k and 5k/s, needed 17s at 10k/s, and was saturated at 20k/s, so the highest tested rate it sustains with drain under 5s is 5k/s.

Runs from before `--max-drain` (2PC 50/75/100% at delay 0, 25/50% at 500us) used a 2-minute per-request deadline instead. They have no `status` field; their saturation shows up as `rpc_error` deadline expirations and a drain of about 120s.

## Checker

After the run drains (or hits the drain bound and the sequencer/coordinators stop):

- **I1**: no negative balances
- **I2**: total cents equal `numShards * accountsPerShard * startingBalance`
- **ACCOUNTS**: dumped account count equals `numShards * accountsPerShard`, with no duplicates
- **I3** (sequencer mode): replay the epoch log on a single-threaded reference ledger with the same debit and credit steps, then compare with the shard dumps

```bash
go run ./cmd/check -addrs 127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053,127.0.0.1:50054 \
  -mode sequencer -epoch-log bench/results/<timestamp>.epochs.log
```

## Manual smoke test

Direct, one shard:

```bash
go run ./cmd/shard -shard-id 0 -num-shards 1 -addr 127.0.0.1:50051
go run ./cmd/loadgen -addrs 127.0.0.1:50051 -duration 5s -rate 50 -payer uniform
go run ./cmd/check -addrs 127.0.0.1:50051
```

## Layout

| Path | Role |
|------|------|
| `cmd/shard` | Shard server (`direct`, `sequencer`, or `2pc`) |
| `cmd/sequencer` | Epoch sequencer |
| `cmd/coordinator` | 2PC coordinator |
| `cmd/loadgen` | Open-loop load generator |
| `cmd/check` | Invariant checker |
| `internal/exec` | Pure apply / debit / credit and 2PC locks |
| `internal/shard` | Direct executor, epoch engine, 2PC shard handlers |
| `internal/sequencer` | Epoch batching and log-before-send |
| `internal/coordinator` | Same-shard fast path and cross-shard 2PC |
| `internal/rpcdelay` | Client delay interceptor |
| `internal/shardmap` | FNV account → shard mapping |
| `bench/run.sh` | Local 4-shard benchmark driver |

See `BUGLOG.md` for incident notes.
