# deterministic-payments-ledger

A sharded in-memory payments ledger in Go. Milestone 1 is same-shard transfers. Milestone 2 adds cross-shard transfers two ways: a Calvin-style sequencer with deterministic shard execution, and a two-phase commit (2PC) baseline. Both modes share one open-loop load generator and checker.

**Headline.** Unreplicated Calvin **wait-account** with escrow on, hashed Zipf 1.2 or uniform, sized hot balances, 50% cross-shard, 500µs delay, retries off, and simulated fsync. Highest rate that all three seeds sustained, single pass, 15s. Sustained means status drained, drain < 1s, p99 < 100ms, and success ≥ 0.99. The strongest **2PC** variant is parallel wait-die. Calvin used one load generator at every measured rate; a second generator was not required. Sim 1ms Calvin sources: `bench/results/hysteresis-calvin-20270101T051325Z/points.jsonl`. Sim 3ms Calvin sources: `bench/results/hysteresis-calvin-3ms-20270101T142138Z/points.jsonl`. 2PC sources: `bench/results/headline-2pc-20261231T134634Z/points.jsonl`, `bench/results/headline-2pc-rest-20261231T160509Z/points.jsonl`, `bench/results/headline-2pc-escrow-off-20261231T235051Z/points.jsonl`. Drivers: `bench/hysteresis-calvin-knee.sh`, `bench/hysteresis-calvin-3ms-knee.sh`, `bench/headline-calvin-knee.sh`, `bench/headline-2pc-knee.sh`, `bench/headline-unrepl-run.sh`, `bench/headline-unrepl-dual.sh`, `bench/headline-settle.sh`, `bench/hysteresis-fixed-knee.sh`.

| sim fsync | payer | Calvin wait-account escrow on | wait-die 2PC escrow on | Calvin / 2PC |
|---|---|---:|---:|---:|
| 1ms | Zipf | 92k/s | 18k/s | 5.11 |
| 1ms | uniform | 78k/s | 26k/s | 3.00 |
| 3ms | Zipf | 76k/s | 8k/s | 9.50 |
| 3ms | uniform | 64k/s | 24k/s | 2.67 |

Wait-die 2PC with escrow off, Zipf, sim 1ms: **1k/s** on all three seeds. 2k/s seed 1 drained with drain 9.22s and p99 12.5s.

The Calvin cells use the high-load close rule now shipped as the default. Below 15k measured arrivals per second, idle and size closes still apply. At or above 15k/s, those early closes stay off and the epoch closes 5ms after the previous close stamp. The mode turns off only below 12k/s. Epoch boundaries are still chosen by the sequencer and written to the log. The Calvin Zipf sim 1ms knee varies between days: on 2027-01-01, shipped main missed 92k/s on 2 of 3 seeds in the paired run `bench/results/detsim-stage0-paired-20270101T203141Z`. The headline value comes from the official single-pass run. Sim 1ms Zipf sustained 92k/s on seeds 1–3 and failed 94k/s seed 1 (success 0.9894). Sim 1ms uniform sustained 78k/s on seeds 1–3 and failed 80k/s seed 1 (success 0.9890). Sim 3ms Zipf sustained 76k/s on seeds 1–3 and failed 78k/s seed 1 (success 0.9852). Sim 3ms uniform sustained 64k/s on seeds 1–3; 66k/s seed 2 failed (success 0.9890). A fixed 5ms uniform 1ms sweep sustained 80k/s on seeds 1–3 and failed 82k/s seed 1 (success 0.9833). Source: `bench/results/hysteresis-fixed-20270101T111313Z/points.jsonl`.

**Superseded headline (adaptive epochs before high-load hysteresis).** These numbers used idle and size closes at every load. Calvin uniform sim 1ms sustained 42k/s. Some of those epochs closed in about 2.3ms. A fixed 5ms control on that tree sustained uniform 1ms through 50k/s.

| sim fsync | payer | Calvin wait-account escrow on | wait-die 2PC escrow on | Calvin / 2PC |
|---|---|---:|---:|---:|
| 1ms | Zipf | 90k/s | 18k/s | 5.00 |
| 1ms | uniform | 42k/s | 26k/s | 1.62 |
| 3ms | Zipf | 62k/s | 8k/s | 7.75 |
| 3ms | uniform | 66k/s | 24k/s | 2.75 |

Superseded Calvin source: `bench/results/headline-calvin-20261231T164940Z/points.jsonl`. Fixed 5ms control: `bench/results/headline-calvin-fixed5-20270101T002459Z/points.jsonl`. Diagnostic source: `bench/results/headline-calvin-anomaly-20270101T000545Z/points.jsonl`.

**Superseded headline (Milestone 3).** These earlier numbers used a 2PC path that still scanned the whole idempotency-key map on every commit, with a 4000-commit window. Calvin Zipf was reported at the single load generator's 40k/s cap.

| sim fsync | payer | Calvin wait-account | wait-die 2PC escrow on | wait-die 2PC escrow off |
|---|---|---:|---:|---:|
| 1ms | Zipf | at least 40k/s | 16k/s | 1k/s |
| 1ms | uniform | 40k/s | 20k/s | |
| 3ms | Zipf | at least 40k/s | 6k/s | 1k/s failed |
| 3ms | uniform | 30k/s | 12k/s | |

Milestone 3 source: `bench/results/sim-fsync-20261226T013259Z/points.jsonl`.

The Milestone 3 fairness table below is **wait-shard** sequencing (not wait-account) and remains the labelled comparison for escrow slicing at real fsync through **16k/s** sequencer escrow-on.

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

`--mode=sequencer` sends every transfer to the sequencer. The sequencer batches payments into epochs, appends each epoch to a log, and streams the epoch to every shard. An epoch closes when the batch reaches a size target that grows with the offered arrival rate, when no payment has arrived for a short idle gap, or when the 5ms cap is hit, and never sooner than the epoch-log sync gap. The sequencer chooses the boundary and records it in the log, so shards still apply a fixed epoch. Shards apply epochs in number order. Cross-shard decisions are buffered per destination shard and sent as one `ExchangeChecks` batch. Before a shard waits for an incoming decision, and again at the end of each epoch, it flushes every buffered outgoing decision.

In sequencer mode a payment can be retried safely (see [Idempotent retries](#idempotent-retries)) and hot accounts can be split into slices (see [Escrow for hot accounts](#escrow-for-hot-accounts)). 2PC does not implement client retries. `--twopc-escrow=on` gives 2PC shards hot-account reservations for the accounts named by `--hot-balances`. `bench/run.sh` still gives 2PC shards the same sized `--hot-balances` as sequencer runs, so a Zipf hot account does not run dry and the two modes are compared on the same money.

`--mode=2pc` sends every transfer to a coordinator. Same-shard transfers take one hop to that shard. Cross-shard transfers prepare both accounts in account-ID order, then commit or abort both. Coordinator crash recovery is out of scope for this milestone.

`--cross-shard-pct` (0-100) is the percent of transfers whose payee is on a different shard from the payer. The payer is still chosen by Zipf or uniform.

`--inject-delay` sleeps on the client before each outbound RPC (load generator, sequencer to shards, shard to shard, coordinator to shards). Default 0. macOS has no `tc netem`, so this stands in for network delay. The sleep is once per unary RPC and once when a stream starts, not once per stream message. The value is recorded in the result JSON.

`--hot-placement=hashed|shard0` chooses how Zipf ranks map onto accounts. The default, `hashed`, applies a seeded permutation in `shardmap.RankOrder` so the hottest accounts spread across every shard. `shard0` keeps the old order, ranks `0..accountsPerShard-1` on shard 0, so earlier results stay reproducible. `loadgen.newPayerPlan`, `cmd/hotbalances`, sequencer `PROMOTE` (`shardmap.HottestWith`), and the shard and checker `--hot-balances` flags all use that same mapping. The setting is recorded as `config.hot_placement` and as the `hot_placement` column in `bench/results/index.csv`.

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
- **2PC** at 20k/s keeps up with no cross-shard traffic and falls behind once cross-shard transfers lock hot accounts. With 500us delay it drains in 17s at 25% cross-shard and is saturated (still had requests outstanding at the 60s drain bound) at 50%, 75% and 100%. At delay 0 every point drained, but in 3 to 49s. The delay-0 points are not monotonic in the cross-shard percentage (25% and 50% are worse than 75% and 100%, and the load generator scheduled only about 80% of the offered rate at 25% and 50%), so treat them as noisy.
- **Ceiling at 50% cross-shard, 500us delay** (15s runs; sustained means the run drained in under 5s):

  | rate | sequencer drain, p99 | 2PC drain, p99 |
  |---|---|---|
  | 2k | 0.01s, 12ms | 0.00s, 4ms |
  | 5k | 0.01s, 12ms | 0.00s, 7ms |
  | 7k | | 0.02s, 66ms |
  | 8k | | 1.9s, 1.6s |
  | 10k | 0.01s, 13ms | 7.7s, 7.1s |
  | 20k | 0.01s, 20ms | 46.7s, 45s |
  | 25k | 0.03s, 30ms | |
  | 30k | 0.65s, 0.70s | |
  | 35k | 1.8s, 1.7s | |
  | 40k | 9.3s, 12.7s | |

  The table above was measured before `BUG-016` (per-peer outbound `ExchangeChecks` workers). With `BUG-016` fixed and `--hot-placement=shard0`, sequencer mode with `escrow=off` sustained **50k/s** at Zipf 1.2 (`drain 0.25s`, `p99 358ms`). That placement put the hottest ranks on shard 0. The hashed results in Milestone 3 are the primary Zipf comparison.

- **2PC coordinator count is not the bottleneck (`COORDINATORS=2` is optimal).** Sweeping `5k, 7k, 8k, 10k/s` at 50% cross-shard, 500us delay, Zipf 1.2 (15s, retries off; `2pc-coord-sweep` rows in `bench/results/index.csv`) across 2, 4, and 8 coordinators gives:

  | rate | 2 coordinators (drain, p99, per-coord CPU) | 4 coordinators (drain, p99, per-coord CPU) | 8 coordinators (drain, p99, per-coord CPU) |
  |---|---|---|---|
  | 5k | 0.00s, 6.7ms (12.3s) | 0.00s, 7.1ms (8.0s) | 0.00s, 7.8ms (5.0s) |
  | 7k | 0.01s, 25.8ms (17.0s) | 0.02s, 66.1ms (11.6s) | 0.37s, 321ms (7.3s) |
  | 8k | 1.42s, 1.13s (19.8s) | 2.45s, 2.11s (13.5s) | 3.78s, 3.43s (8.2s) |
  | 10k | 7.53s, 6.90s (24.3s) | 8.72s, 8.10s (16.5s) | 10.16s, 9.50s (10.0s) |

  Median latency stays 2.9 to 3.5ms at every point because cold accounts never queue, while tail latency and drain are set by Shard 0's exclusive lock on `acct-000000` held across delayed network RTTs. Adding coordinators on one 10-core machine slightly increases loopback RTT and lock hold time, so **2 coordinators** gives the highest ceiling and lowest tail latency and is used for all 2PC results.

- **Skew reverses the sequencer-vs-2PC result.** Under **uniform payers** (50% cross-shard, 500us delay, 15s, retries off; `uniform-knee` rows in `bench/results/index.csv`), **2PC sustains every rate from 6k to 18k/s with 0.00s drain, p50 2.7-3.1ms and p99 4.1-6.3ms** (per-account lock utilization `< 0.7%` across 4,000 accounts), whereas sequencer mode sustains **8k/s** (`0.01s` drain, `p50 11.2ms`, `p99 18.8ms`) and hits its capacity knee at **~9.0k/s** (`10k/s` drains in `1.60s`, `p50 776ms`) because multi-directional cross-shard dependencies stall the single-pass shard executors sequentially on `ExchangeChecks` RPCs. With `--inject-delay 0`, sequencer uniform sustains the full 6k-18k/s sweep at `0.01s` drain and `p50 6.6-7.6ms`.

All 2PC numbers above were measured after the BUG-013 fix (coordinator never abandons a decided commit; lock release wakes one waiter at a time). That fix roughly doubled 2PC throughput under overload.

## Idempotent retries

A client that times out cannot tell whether its payment was applied, so it retries with the same idempotency key. Sequencer mode makes that safe.

- **The debit shard is the authority.** Each shard keeps an applied-key table (key to stored result and the epoch it was applied in). Before debiting, the debit shard looks the key up. A known key returns the stored result with `duplicate=true`, applies nothing, and sends the credit shard a duplicate decision so the credit is skipped. A rejected result is stored too, and a retry of a rejected payment returns the same rejection.
- **Expiry is by logged epoch time, never by replay wall clock.** The sequencer writes each epoch's close time into the log. A key stays while that logged time is at most 20s after the apply. Every replica of the log therefore agrees on exactly which keys exist at every point, and the checker can replay it. Logs with no close time still expire by epoch number.
- **The window rule:** the retention is at least the client retry window, and at least the Milestone 4 window of 4000 epochs at 5ms, which is 20s. The default `--dedupe-window` is 20s, twice the default 10s retry window. The load generator refuses a shorter window. A window below the retry window can let a late retry apply twice; checker invariant I5 exists to catch that.
- **Load generator retries** (`--retry-window`, default 10s; `--attempt-timeout`, default 2s): a failed attempt is resent with the same key after `50ms * 2^k` (capped at 2s) times a random factor in [0.5, 1.5), and only if the retry would start inside the window. A payment still unanswered when the window ends is recorded as `outcome_unknown`, not as a rejection.
- **`--drop-reply-pct`** (sequencer): after the payment has been applied, drop the client's reply with this probability. The client sees only its own deadline and retries. That is the only way to exercise the duplicate path with a real lost reply.

A key is not remembered across a restart in this milestone (the sequencer and shards do not recover), and a key reused with different accounts is not detected.

## Escrow for hot accounts

Under Zipf skew a few accounts are the payer of most transfers, and every one of those transfers is cross-shard when the payee lives elsewhere. Escrow splits a hot account into slices, one per slice shard, so a payment from it can execute on the payee's shard alone.

- **Promotion.** The sequencer logs an epoch of PROMOTE operations before any client payment (`--hot-accounts K` names the K hottest accounts). The home shard keeps `base + remainder` and sends every other slice shard `balance / slices`. A PROMOTE carries its slice count, so shards need no escrow configuration, and every shard (slice holder or not) records the account in its escrow table.
- **Slice choice.** Slice shards are `[home, home+1, ...]` modulo the shard count, so the home shard always has a slice. A debit of an escrowed account draws from the slice on the payee's shard when the account has one there, otherwise from the home slice. A credit to an escrowed account goes to the slice on the debiting shard when there is one, otherwise home. That rule, `escrow.Table.Route`, is the only place it lives. The shards use it to decide who executes, the sequencer uses it to decide which shard's result answers the client (`ReporterShard`), and the checker uses it to replay.
- **The cost.** A debit can only use one slice. A payment larger than that slice is rejected with `slice_insufficient` even though the account as a whole could pay. The checker counts these and, by replaying the same log with escrow off, how many of them the plain ledger would have accepted (**false rejections**). Money is never lost or created: slices plus balances always sum to the total (I2).
- **Rebalancing** moves money between slices with a REBALANCE operation naming the account, donor shard, recipient shard and a divisor; the donor gives `floor(slice / divisor)`. It travels as a decision like any cross-shard message, and an operation naming a shard without a slice does nothing on any shard.

| `--escrow` | what happens after promotion |
|---|---|
| `off` | nothing is promoted (the hot accounts still get the sized balances below, so modes share the same money) |
| `static` | nothing: slices stay where promotion put them |
| `static-periodic` | every `--rebalance-every-epochs` (default 40) the sequencer evens out every hot account exactly: it collects every slice into the home shard (divisor 1), then hands slice `k` a `1/(S-k+1)` share of what is left |
| `on` | a shard whose slice is below `--rebalance-threshold` (default 0.25) of its initial size, and that has been drawn on since its last request and waited `--rebalance-cooldown-epochs` (default 10), asks; the sequencer turns the request into a REBALANCE with the next other slice shard (round-robin) as donor and divisor 2 |

- **A READ is sequenced** like a payment (`Sequencer.Read`). Each slice shard reports its slice at that point in the log and the sequencer sums them, so a read of an escrowed account sees exactly the operations before it. A plain account is read from its home shard.
- **Demotion** (merging the slices back into one balance) is out of scope for this milestone and is future work. Today a promoted account stays promoted.

Why slice choice and rebalancing must be logged or deterministic: every shard must make the same decision about where a payment runs and how much each slice holds, or two shards disagree about which one debits (the payment applies twice or not at all) and the replay cannot reproduce the state. Slice choice is deterministic: a pure function of the logged PROMOTE and the payment. Rebalancing involves a decision that depends on live state (which slice is short), so a shard only asks, outside the log, and the sequencer's choice of donor and amount is then written into the epoch log as an ordinary operation that every shard applies in order.

### Sizing the hot accounts

For the K hottest accounts the harness sets starting balances so that each can pay out about 1.2x what it is expected to pay over the run:

```
start(rank) = ceil( 1.2 * rate * duration * P(rank) * mean_amount )
P(rank) = (1 + rank)^-s / sum_{k=1..N} k^-s        (Zipf, s > 1, N accounts)
P(rank) = 1 / N                                    (uniform payer)
mean_amount = (min_amount + max_amount) / 2        (50.5 at 1..100)
```

`cmd/hotbalances` prints the list; `bench/run.sh` computes it whenever `HOT_ACCOUNTS > 0` and gives it to the shards and the checker as `--hot-balances`. The account IDs follow `--hot-placement` and `--seed`. The same balances are used in every escrow mode, `off` included, and in 2PC. An account sized this way is solvent in aggregate, so a rejection under escrow comes from slicing, not from the account running dry. Because the hottest account pays out only 1.2x what it is expected to, a uniform payer gives each hot account just 9,090 cents.

### Running E2

```bash
./bench/e2.sh                        # 5 payer settings x 4 escrow modes, 20k/s, 30s, retries off
RATE=7000 HOT_PLACEMENT=hashed ./bench/e2.sh   # hashed matrix below the measured knee
ONLY=zipf1.2 ./bench/e2.sh           # one payer setting
./bench/retry_run.sh                 # escrow on, Zipf 1.2, 5% of replies dropped (retries on)
RATE=6000 ONLY=uniform LABEL_SUFFIX=" 6k" ./bench/e2.sh
```

Per-run knobs for `bench/run.sh`: `ESCROW`, `HOT_ACCOUNTS`, `ESCROW_SLICES`, `REBALANCE_THRESHOLD`, `REBALANCE_EVERY_EPOCHS`, `DEDUPE_EPOCHS`, `RETRY_WINDOW`, `ATTEMPT_TIMEOUT`, `DROP_REPLY_PCT`, `HOT_PLACEMENT`, `HOT_BALANCES` (computed when unset). `bench/e2.sh` defaults `RETRY_WINDOW=0s` so capacity and skew runs are not distorted by client retry amplification. Each result JSON records all knobs plus per-process CPU seconds (`cpu_seconds`, whole-run totals from `ps`).

`bench/run.sh` also caps each run at `duration + max-drain + 120s`. A run that hits the cap is recorded as `aborted: exceeded time cap` with whatever result JSON exists (`BUG-018`).

### Simulated fsync sweeps and dual loadgen

`--fsync=sim` sleeps `--fsync-sim-latency` independently on each node's log (shards overlap). Sweeps use Calvin wait-account versus 2PC, seeds 1–3, Zipf and uniform, escrow on/off, and stop each series at the first non-sustained rate (status drained, `drain < 1s`, `p99 < 100ms`, `success ≥ 0.99`):

```bash
OUT=bench/results/sim-fsync-$(date -u +%Y%m%dT%H%M%SZ) ./bench/sim_fsync.sh          # PHASE=sweep
OUT=bench/results/sim-fsync-… PHASE=e2 ./bench/sim_fsync.sh                      # false-rejection matrix
OUT=bench/results/sim-fsync-… ./bench/sim_fsync_loop.sh                          # retry on AC until done
./bench/measure_single_log_fsync.sh                                              # real single-log p50/p99
./bench/dual_loadgen_ceiling.sh                                                  # 50k/60k/80k, two loadgens
SEED=3 SEEDS="3 4" RATES="60000 80000" ESCROWS=off ./bench/dual_loadgen_ceiling.sh
```

Summaries land in `OUT/points.jsonl` (`bench/results/sim-fsync-20261226T013259Z` is the reference sweep). Zipf all-seed knees from that file: sim 1ms Calvin wait-account **40k/s** escrow off and on; wait-die 2PC **16k/s** escrow on and **1k/s** escrow off. Sim 3ms Calvin wait-account **40k/s** escrow off and on; wait-die 2PC **6k/s** escrow on; wait-die escrow off fails **1k/s**.

Highest all-seeds **uniform** rates from the same `points.jsonl` (Calvin wait-account, and the strongest 2PC policy at that escrow setting):

| sim fsync | Calvin escrow-off | Calvin escrow-on | strongest 2PC escrow-off | strongest 2PC escrow-on |
|---|---|---|---|---|
| 1ms | 40k/s | 40k/s | wait-die 16k/s | wait-die 20k/s |
| 3ms | 30k/s | 30k/s | wait-die 12k/s | wait-die 12k/s |

Sim 3ms Calvin uniform all-seed is **30k/s** because some seeds miss 40k/s on p99 (seed 3 escrow-off p99 267ms; escrow-on seeds 1–3 p99 168–247ms).

Dual loadgen splits offered rate across two processes. The first pair used generator seeds 1 and 2 with hot balances from seed 1 (`bench/results/dual-loadgen-20261226T045955Z/points.jsonl`). Escrow-off max p99 there: 50k/s 13.1ms, 60k/s 90.6ms, 80k/s 32.6ms. Escrow-on 80k/s max p99 was 156ms, so that point did **not** sustain. Seed 3 used generator seeds 3 and 4 with hot balances from seed 3 (`bench/results/dual-loadgen-20261226T051845Z/points.jsonl`): escrow off sustained 60k/s (max p99 10.8ms, drain 0.008s, success 1.0) and 80k/s (max p99 13.9ms, drain 0.007s, success 1.0). Dual-loadgen escrow off therefore sustained through **80k/s** on the measured seed pairs. `points.jsonl` `max_p99` is the max of the two generators, not a merged histogram. At 80k/s the seed 1+2 escrow-off run used ~170% CPU per loadgen and ~235% sequencer CPU; the seed 3 pair used ~172% / ~170% loadgen and ~240% sequencer.

**Escrow.** Under sim 1ms at 500/s, static slices false-reject about **9.5–11.4%** of Zipf transfers; static-periodic and on stay about **0–0.08%** (`sim 1ms e2` rows in `sim-fsync-20261226T013259Z/points.jsonl`). Escrow lifts Zipf wait-die 2PC from **1k/s** to **16k/s** under that skew. It does not raise Calvin wait-account's sim-fsync Zipf throughput (40k/s escrow off and on, the single load generator limit). Dual-loadgen escrow on missed the p99 bound at 80k/s (max p99 156ms).

**Measured bounds outside the sim sweep.** Phase C C1 seed 1, real shared-disk fsync, Calvin wait-account Zipf 1.2 cross 50%: 40k/s escrow-off p99 28.2ms (`bench/results/20261225T230428Z.json`) and escrow-on p99 13.8ms (`bench/results/20261225T231040Z.json`). Those 40k/s real-fsync points are seed 1 only. Real fsync at 2k/s: Calvin wait-account passed at p99 ~13ms (`20261225T230158Z`, `20261226T003928Z`); parallel no-wait 2PC failed (p99 17.7s, success 0.69, `20261226T003946Z`). Fsync off, Phase C C4 seed 1: Calvin escrow-off held 40k/s at p99 8.8ms. Escrow-on fsync-off stopped at 20k/s on a one-off p99 miss (114.6ms); a labeled repeat of 20k/s passed (`20261226T013105Z`, p99 7.2ms). 30k/s and 40k/s escrow-on fsync-off were not measured.

### Milestone 3 findings (Apple M5, 4 shards, hashed placement, 50% cross-shard, 500us delay, retries off, K=10 hot accounts)

Hashed placement is the primary result. The earlier shard0 numbers are kept below as a labelled comparison: that placement put about 93% of Zipf 1.2 cross-shard debits on shard 0, so the sequencer saw mostly one-way traffic and looked much faster than it does when hot accounts are spread out.

**Realized share of cross-shard debits originating on each shard** (escrow off, 7k/s, 30s, seeds 1-5, mean [min..max]):

| payer | shard 0 | shard 1 | shard 2 | shard 3 |
|---|---|---|---|---|
| zipf 1.1 | 23.7% [19.2..30.1] | 26.9% [15.3..35.0] | 29.4% [17.7..45.6] | 20.0% [17.1..23.5] |
| zipf 1.2 | 23.3% [17.2..33.0] | 27.4% [12.7..38.2] | 30.6% [15.5..51.5] | 18.7% [14.6..23.4] |
| zipf 1.5 | 22.3% [11.0..43.9] | 28.9% [6.8..49.0] | 34.0% [9.2..67.9] | 14.8% [7.7..22.6] |

A single seed is uneven because the ten hottest accounts are a random subset of shards. Across seeds the mass is spread. On the same Zipf 1.2 seed 1 workload, shard0 placement put 93.4% of cross-shard debits on shard 0 (`knee-shard0 seq off zipf1.2 d500 8k s1`: 93.4 / 3.6 / 1.8 / 1.3). Hashed seed 1 at 7k was 33.0 / 22.7 / 29.0 / 15.3.

**Zipf 1.2 knee, hashed, 15s, seed 1.** Wall ok/s is `ok / (duration + drain)`. No point in the requested lists hit `saturated: did not drain`. The knee below is the first rate whose drain exceeded 1s or whose p50 left the low-millisecond band. Sweeps stopped only on the harness saturated status, so every listed rate was run.

| mode | rate | wall ok/s | drain s | p50 ms | p99 ms |
|---|---|---|---|---|---|
| sequencer off | 6k | 5,988 | 0.01 | 10.63 | 23.55 |
| sequencer off | 8k | 7,985 | 0.01 | 11.81 | 26.16 |
| sequencer off | 10k | 9,025 | 1.64 | 958.98 | 1,876.99 |
| sequencer off | 12k | 9,095 | 4.82 | 2,289.66 | 4,792.32 |
| sequencer on | 6k | 5,989 | 0.01 | 7.32 | 19.44 |
| sequencer on | 8k | 7,987 | 0.01 | 7.72 | 13.68 |
| sequencer on | 10k | 10,004 | 0.01 | 8.65 | 13.57 |
| sequencer on | 12k | 12,010 | 0.01 | 8.84 | 13.78 |
| sequencer on | 16k | 15,694 | 0.30 | 91.71 | 319.74 |
| sequencer on | 20k | 18,254 | 1.44 | 903.17 | 1,495.04 |
| sequencer on | 30k | 17,542 | 9.72 | 4,481.02 | 9,633.79 |
| sequencer on | 40k | 17,988 | 18.05 | 8,667.14 | 17,924.10 |
| 2PC, 2 coordinators | 4k | 4,004 | 0.00 | 2.88 | 4.87 |
| 2PC, 2 coordinators | 6k | 5,991 | 0.00 | 2.97 | 7.70 |
| 2PC, 2 coordinators | 7k | 6,986 | 0.01 | 3.06 | 14.21 |
| 2PC, 2 coordinators | 8k | 7,989 | 0.00 | 3.12 | 70.59 |
| 2PC, 2 coordinators | 10k | 6,091 | 9.65 | 3.32 | 16,138.24 |

Sequencer off still keeps up at 8k/s (drain 0.01s, p50 11.8ms) and knees at 10k/s, after which it serves about 9.0-9.1k/s. Sequencer on stays at p50 under 9ms through 12k/s and is queueing by 16k/s. At 20k/s and above, `on` also records `slice_insufficient` rejections (29 at 20k, 16,378 at 30k, 5,340 at 40k). 2PC stays at p50 about 3ms through 8k/s, with p99 rising to 71ms at 8k, and falls behind at 10k/s (drain 9.65s, p99 16s). The lowest sequencer knee is therefore 10k/s. The E2 matrix below runs at **7k/s**, about 70% of that knee, and below the on and 2PC knees as well.

**Per-epoch wait counters** at 8k/s, Zipf 1.2, 15s, seed 1. These counters were logged on the knee runs by temporary instrumentation that is not in the committed tree. A blocking wait is a `decisionBox.wait` that did not find the decision already buffered. Time blocked is the sum of those waits. A role flip is this shard switching between debit and credit on consecutive cross-shard payments. A chain flip is a payment whose debit shard is the previous payment's credit shard. Means are over every epoch in the run.

| placement | escrow | shard | blocking waits/epoch | blocked ms/epoch | role flips/epoch | chain flips/epoch |
|---|---|---|---|---|---|---|
| hashed | off | 0 | 2.96 | 3.98 | 4.78 | 4.62 |
| hashed | off | 1 | 3.25 | 4.02 | 4.33 | 4.62 |
| hashed | off | 2 | 3.05 | 3.95 | 4.64 | 4.62 |
| hashed | off | 3 | 3.45 | 4.07 | 3.47 | 4.62 |
| hashed | on | 0 | 1.76 | 1.78 | 1.81 | 2.05 |
| hashed | on | 1-3 | 1.68-1.80 | 1.70-1.79 | 1.80-1.87 | 2.05 |
| shard0 | off | 0 | 0.43 | 0.51 | 0.82 | 0.79 |
| shard0 | off | 1-3 | 1.45-1.56 | 1.16-1.20 | 0.42-1.10 | 0.79 |
| shard0 | on | 0 | 0.54 | 0.53 | 0.73 | 0.68 |
| shard0 | on | 1-3 | 1.25-1.37 | 1.05-1.11 | 0.32-0.82 | 0.68 |

Under shard0 placement, shards 1-3 found about 5.0 decisions per epoch already buffered at 8k off, and chain flips stayed under 1 per epoch. Hashed placement raises chain flips from 0.79 to 4.62 per epoch and makes every shard block for about 4ms per epoch. That is the same multi-directional wait that caps uniform payers near 9k/s. Escrow on cuts the hashed waits about in half, which is why its knee is higher.

**E2 at 7k/s, 30s, hashed, seeds 1-5.** Every run drained and passed I1, I2, ACCOUNTS, I3 and I5. Cells are mean [min..max]. Windowed ok/s and wall ok/s agree because every run drained in 0.01s.

| payer | escrow | windowed ok/s | wall ok/s | p50 ms | p99 ms | false rejections | rebalances/s |
|---|---|---|---|---|---|---|---|
| zipf1.1 | off | 7,012 [7,008..7,018] | 7,010 [7,005..7,016] | 9.82 [9.47..9.97] | 15.87 [14.55..16.91] | 0.000% | 0.0 |
| zipf1.1 | static | 6,428 [6,418..6,435] | 6,426 [6,416..6,434] | 8.22 [8.08..8.40] | 13.32 [12.77..14.00] | 8.324% [8.240..8.421] | 0.0 |
| zipf1.1 | static-periodic | 7,012 [7,008..7,018] | 7,010 [7,006..7,016] | 8.70 [8.54..9.19] | 21.85 [21.60..22.06] | 0.000% | 298.0 |
| zipf1.1 | on | 7,012 [7,008..7,018] | 7,010 [7,006..7,015] | 8.50 [8.32..9.06] | 13.24 [13.02..13.77] | 0.000% | 111.4 [109.8..113.2] |
| zipf1.2 | off | 7,012 [7,006..7,020] | 7,010 [7,004..7,017] | 9.77 [9.30..10.05] | 15.29 [14.51..16.17] | 0.000% | 0.0 |
| zipf1.2 | static | 6,289 [6,278..6,295] | 6,288 [6,276..6,294] | 8.08 [7.76..8.58] | 12.51 [12.05..12.95] | 10.303% [10.204..10.431] | 0.0 |
| zipf1.2 | static-periodic | 7,012 [7,006..7,020] | 7,010 [7,005..7,018] | 8.54 [8.32..8.74] | 21.94 [21.76..22.54] | 0.000% | 298.4 [298.0..300.0] |
| zipf1.2 | on | 7,012 [7,006..7,020] | 7,010 [7,004..7,018] | 8.54 [8.11..8.70] | 13.18 [13.11..13.37] | 0.000% | 114.6 [110.8..119.8] |
| zipf1.5 | off | 7,013 [7,008..7,020] | 7,011 [7,006..7,018] | 9.36 [8.51..9.98] | 14.44 [13.16..15.29] | 0.000% | 0.0 |
| zipf1.5 | static | 5,942 [5,931..5,954] | 5,940 [5,930..5,952] | 7.24 [7.13..7.38] | 11.23 [11.10..11.41] | 15.273% [15.170..15.379] | 0.0 |
| zipf1.5 | static-periodic | 7,013 [7,008..7,020] | 7,011 [7,007..7,018] | 7.41 [7.32..7.68] | 20.50 [20.27..21.15] | 0.000% | 298.0 |
| zipf1.5 | on | 7,013 [7,008..7,020] | 7,011 [7,006..7,018] | 7.33 [7.17..7.69] | 11.38 [11.18..11.89] | 0.000% | 118.0 [114.2..119.9] |

Differences larger than seed spread:

1. `static` false rejections (8.32%, 10.30%, 15.27%) and the matching wall-throughput drop. The ranges do not overlap the other three modes. `static-periodic` has 0 false rejections in all 15 runs. `on` has 0 false rejections in 14 runs; Zipf 1.2 seed 5 recorded 1 false rejection (0.0005%).
2. `static-periodic` p99 (21.85, 21.94, 20.50 ms) sits entirely above `off` and `on` at every skew, and its rebalance rate is 298/s against about 111-120/s for `on`.
3. `on` p50 is entirely below `off` p50 at Zipf 1.1, 1.2 and 1.5. Windowed and wall ok/s of `off`, `static-periodic` and `on` overlap.

### Shard0 placement comparison (labelled; not the primary result)

These runs used `--hot-placement=shard0`, 20k/s, 30s, retries off, after `BUG-016` and `BUG-017`. Each Zipf cell is mean [min..max] across seeds 1-5.

| payer | escrow | ok/s | p50 ms | p99 ms | false rejections | rebalances/s |
|---|---|---|---|---|---|---|
| zipf1.1 | off | 20,016 [20,002..20,031] | 9.17 [8.97..9.59] | 16.23 [15.07..17.89] | 0.000% | 0.0 |
| zipf1.1 | on | 20,016 [20,002..20,031] | 9.30 [8.86..9.62] | 15.17 [14.21..16.54] | 0.000% | 128.0 [125.2..130.9] |
| zipf1.2 | off | 20,016 [19,997..20,034] | 8.44 [8.08..9.02] | 14.33 [13.83..14.94] | 0.000% | 0.0 |
| zipf1.2 | on | 20,016 [19,997..20,034] | 8.60 [8.37..8.91] | 14.27 [13.89..14.94] | 0.000% | 127.4 [125.0..129.8] |
| zipf1.5 | off | 20,017 [19,999..20,033] | 7.41 [7.10..7.56] | 11.48 [11.28..11.84] | 0.000% | 0.0 |
| zipf1.5 | on | 20,017 [19,999..20,033] | 7.01 [6.86..7.38] | 10.60 [10.40..11.13] | 0.000% | 128.0 [125.0..132.0] |

Shard0 Zipf 1.2 also sustained 45k/s with drain under 0.03s for both escrow off and on, and the 50k knee favoured on (p50 69ms vs 141ms). That capacity came from concentrating hot debits on shard 0. The same binary with hashed placement does not sustain 20k/s with escrow off: the 30s 20k run drained in 38s with p50 17s (`bench/results/20261225T175337Z.json`). At 8k and 10k, shard0 off still drains in 0.01s with p50 7.1ms and 6.4ms, while hashed off is already at p50 959ms at 10k.

The shard0 `static` false-rejection rates were 8.09%, 10.15% and 15.11%, close to the hashed 7k rates, because slicing still rejects when one slice cannot cover the debit. The throughput collapse of shard0 Zipf was not caused by escrow; it was hidden by one-way decision traffic.

### Shard0 Zipf tables and uniform runs

The Zipf rows in the next table used `--hot-placement=shard0`. They are the placement artifact: hot ranks lived on shard 0, so Zipf looked able to sustain 20k/s. The uniform rows do not depend on Zipf rank order.

All runs below were taken after fixing `BUG-016` (per-peer outbound `ExchangeChecks` workers in `StartSequencerWith`) and `BUG-017` (sequencer drops unsequenced `inbox` operations whose client context already expired; `bench/e2.sh` defaults `RETRY_WINDOW=0s`), and all passed I1, I2, ACCOUNTS, I3 and I5. Earlier pre-fix runs on `1bda2d0` remain in `bench/results/index.csv` for comparison. For Zipf 1.1, 1.2 and 1.5 each cell is **mean [min..max] across seeds 1-5** (`escrow-idempotency <mode> <payer> s1..s5`); Zipf 2.0 and uniform cells are seed 1.

| payer | escrow | ok/s | p50 ms | p99 ms | false rejections | rebalances/s | max drain s | checker |
|---|---|---|---|---|---|---|---|---|
| uniform (20k offered) | off | 20,008 (8,422 wall) | 19,022 | 41,026 | 0.00% | 0.0 | 41.3 | PASS |
| uniform (20k offered) | static | 20,009 (8,564 wall) | 18,055 | 39,846 | 0.00% | 0.0 | 40.1 | PASS |
| uniform (20k offered) | static-periodic | 20,008 (8,377 wall) | 19,694 | 41,452 | 0.00% | 44.0 | 41.7 | PASS |
| uniform (20k offered) | on | 20,009 (8,548 wall) | 18,432 | 40,043 | 0.00% | 0.0 | 40.2 | PASS |
| zipf1.1 (seeds 1-5) | off | 20,016 [20,002..20,031] | 9.17 [8.97..9.59] | 16.23 [15.07..17.89] | 0.000% [0..0] | 0.0 [0..0] | 0.01 | PASS |
| zipf1.1 (seeds 1-5) | static | 18,398 [18,385..18,414] | 8.79 [8.70..9.02] | 14.67 [14.15..15.68] | 8.086% [8.048..8.154] | 0.0 [0..0] | 0.01 | PASS |
| zipf1.1 (seeds 1-5) | static-periodic | 20,016 [20,001..20,031] | 9.33 [9.14..9.75] | 23.61 [23.01..24.32] | 0.000% [0..0] | 298.0 [298..298] | 0.01 | PASS |
| zipf1.1 (seeds 1-5) | on | 20,016 [20,002..20,031] | 9.30 [8.86..9.62] | 15.17 [14.21..16.54] | 0.000% [0..0] | 128.0 [125.2..130.9] | 0.01 | PASS |
| zipf1.2 (seeds 1-5) | off | 20,016 [19,997..20,034] | 8.44 [8.08..9.02] | 14.33 [13.83..14.94] | 0.000% [0..0] | 0.0 [0..0] | 0.01 | PASS |
| zipf1.2 (seeds 1-5) | static | 17,985 [17,967..18,013] | 8.28 [8.17..8.42] | 13.65 [13.30..14.01] | 10.150% [10.089..10.218] | 0.0 [0..0] | 0.01 | PASS |
| zipf1.2 (seeds 1-5) | static-periodic | 20,016 [19,997..20,034] | 8.67 [8.60..8.75] | 23.04 [22.85..23.38] | 0.000% [0..0] | 298.0 [298..298] | 0.01 | PASS |
| zipf1.2 (seeds 1-5) | on | 20,016 [19,997..20,034] | 8.60 [8.37..8.91] | 14.27 [13.89..14.94] | 0.000% [0..0] | 127.4 [125.0..129.8] | 0.01 | PASS |
| zipf1.5 (seeds 1-5) | off | 20,017 [19,999..20,033] | 7.41 [7.10..7.56] | 11.48 [11.28..11.84] | 0.000% [0..0] | 0.0 [0..0] | 0.01 | PASS |
| zipf1.5 (seeds 1-5) | static | 16,993 [16,969..17,026] | 7.33 [7.13..7.86] | 11.42 [11.06..11.88] | 15.107% [15.007..15.171] | 0.0 [0..0] | 0.01 | PASS |
| zipf1.5 (seeds 1-5) | static-periodic | 20,017 [19,999..20,033] | 7.45 [7.26..7.78] | 21.20 [20.77..21.68] | 0.000% [0..0] | 298.0 [298..298] | 0.01 | PASS |
| zipf1.5 (seeds 1-5) | on | 20,017 [19,999..20,033] | 7.01 [6.86..7.38] | 10.60 [10.40..11.13] | 0.000% [0..0] | 128.0 [125.0..132.0] | 0.01 | PASS |
| zipf2.0 (seed 1) | off | 20,000 | 6.67 | 9.12 | 0.000% | 0.0 | 0.01 | PASS |
| zipf2.0 (seed 1) | static | 16,290 | 6.39 | 9.22 | 18.550% | 0.0 | 0.01 | PASS |
| zipf2.0 (seed 1) | static-periodic | 20,000 | 6.67 | 19.36 | 0.000% | 300.0 | 0.02 | PASS |
| zipf2.0 (seed 1) | on | 20,000 | 6.65 | 9.70 | 0.000% | 115.3 | 0.01 | PASS |

Reading the table:

- **Differences larger than seed-to-seed spread (Zipf 1.1, 1.2, 1.5 across seeds 1-5):**
  1. `static` false rejections (`8.09%`, `10.15%`, `15.11%`, seed range `<= 0.16pp`) and the matching `ok/s` drop (`-1,618`, `-2,032`, `-3,024 ok/s`). Half of all transfers stay on Shard 0 where every hot account lives, while Shard 0's slice holds only a quarter of the sized `1.2x` balance (`30%` of expected debits), so Shard 0's slice drains and rejects ~20% of hot-account debits (`18.55%` at Zipf 2.0). `on` and `static-periodic` have **0 false rejections across all 15 runs**.
  2. `static-periodic` tail latency (`p99` `23.6`, `23.0`, `21.2 ms`) vs `off` (`16.2`, `14.3`, `11.5 ms`) and `on` (`15.2`, `14.3`, `10.6 ms`) — non-overlapping by `6-10 ms` at every skew — and rebalance rate (`298/s` vs `125-132/s` for `on`). Every 40 epochs (`200ms`) `evenOutOps` injects 60 chained `OP_REBALANCE` operations across 10 accounts (`~13ms` barrier post-`BUG-016`, `~26ms` pre-`BUG-016`).
  3. At 20k/s, **`off` and `on` have overlapping `ok/s` and `p50` ranges** at Zipf 1.1 and 1.2, and `on` is slightly faster at Zipf 1.5 (`p99` `[10.40..11.13] ms` vs `[11.28..11.84] ms`). The earlier pre-`BUG-016` standing backlog at Zipf 1.1 (`p50` `574ms` `off`, `500ms` `static-periodic`) was real on that binary across seeds, caused by Shard 0's single `outbound` worker serializing `~7.1` decision batches/epoch on top of `10.4%` reverse debits from Shards 1-3; fixing `BUG-016` lowered both to `~9.2-9.3ms`.
- **Why shard0 Zipf sustained 50k/s while uniform collapses past ~9k/s.** Under shard0 Zipf, `loadgen` assigned hot ranks `0..999` to Shard 0 (`93.5%` of cross-shard debits at Zipf 1.2), so decisions flowed mostly one way (`Shard 0 -> Shards 1..3`) in large batches (`8.3` decisions/RPC) and Shards 1-3 found `86%` of incoming decisions already buffered. Hashed placement removes that one-way pattern. Under uniform payers, cross-shard debits split `25%` per shard across all 12 directed pairs; because `Engine.ApplyEpoch` applies each epoch strictly in index order and blocks at `decisionBox.wait` before advancing (`flush-before-wait`), shards repeatedly wait on peers that are themselves blocked at earlier indices (`~1.3` decisions/batch, `~1` sequential `500us` RPC hop per `5.7` payments). That caps uniform wall service rate at **~8.5-9.1k/s** (`40-42s` drain on a 30s 20k/s window; `ok / duration` reports `20,008/s` because `loadgen` divides total drained `ok` by the 30s scheduling window). In the original `1bda2d0` E2 table, `RETRY_WINDOW=10s` (`ATTEMPT_TIMEOUT=2s`) plus `BUG-017` turned that `~6k/s` pre-fix overload into `540-561 ok/s` (`0.97-1.15M` retries and `~583k` `outcome_unknown`). Escrow `on` does not help uniform because `K=10` hot accounts cover only `10 / 4,000 = 0.25%` of payers.

Uniform payer at 6k/s (well below knee) and 9k/s (right at the post-`BUG-016` knee):

| payer | escrow | ok/s | p50 ms | p99 ms | false rejections | rebalances/s | drain s | checker |
|---|---|---|---|---|---|---|---|---|
| uniform 6k/s | off | 6,003 | 9.38 | 14.31 | 0.000% | 0.0 | 0.01 | PASS |
| uniform 6k/s | static | 6,003 | 9.20 | 14.05 | 0.003% | 0.0 | 0.01 | PASS |
| uniform 6k/s | static-periodic | 6,003 | 9.75 | 23.41 | 0.000% | 298.0 | 0.01 | PASS |
| uniform 6k/s | on | 6,003 | 9.21 | 14.36 | 0.000% | 0.2 | 0.01 | PASS |
| uniform 9k/s | off | 9,004 | 14.65 | 47.30 | 0.000% | 0.0 | 0.03 | PASS |
| uniform 9k/s | static | 9,004 | 13.68 | 42.14 | 0.003% | 0.0 | 0.03 | PASS |
| uniform 9k/s | static-periodic | 9,004 | 404.74 | 797.70 | 0.000% | 284.0 | 0.84 | PASS |
| uniform 9k/s | on | 9,004 | 13.75 | 41.63 | 0.000% | 0.1 | 0.03 | PASS |

At 9k/s uniform (just as at 6k/s pre-`BUG-016`, where `static-periodic` had `p50 647ms`), plain epochs already consume nearly the entire 200ms budget, so `static-periodic`'s `~13ms` 60-op even-out barrier every 40 epochs tips the cycle past 200ms and builds a standing queue while the other three modes stay at `p50 ~14ms`.

### Escrow capacity sweep, shard0 placement (Zipf 1.2, 50% cross-shard, 500us delay, 30s, retries off, seed 1)

This sweep used `--hot-placement=shard0`. It is the labelled comparison for the hashed knee above.

| offered rate | `off` ok/s (wall/s) | `off` drain, p50, p99 | `on` ok/s (wall/s) | `on` drain, p50, p99 | `on` rebalances/s |
|---|---|---|---|---|---|
| 20k | 19,997 (19,991) | 0.01s, 8.1ms, 13.7ms | 19,997 (19,990) | 0.01s, 8.1ms, 13.5ms | 124.5 |
| 25k | 24,981 (24,975) | 0.01s, 8.6ms, 15.3ms | 24,981 (24,975) | 0.01s, 8.7ms, 15.4ms | 128.2 |
| 30k | 30,016 (30,006) | 0.01s, 9.8ms, 17.5ms | 30,016 (30,007) | 0.01s, 9.5ms, 18.0ms | 127.1 |
| 35k | 35,012 (35,000) | 0.01s, 10.9ms, 25.0ms | 35,012 (35,001) | 0.01s, 10.0ms, 22.0ms | 126.4 |
| 40k | 40,015 (40,005) | 0.01s, 13.0ms, 36.2ms | 40,015 (40,005) | 0.01s, 12.1ms, 33.7ms | 125.6 |
| 45k | 45,030 (45,010) | 0.01s, 14.2ms, 34.0ms | 45,030 (44,992) | 0.03s, 15.5ms, 128.5ms | 110.0 |
| 50k | 50,013 (49,602) | 0.25s, 141.3ms, 357.6ms | 50,013 (49,837) | 0.11s, 69.1ms, 150.8ms | 46.3 |
| 60k | 51,246 (33,781) | 15.51s, 2,517ms, 19,907ms | 59,339 (39,257) | 15.35s, 2,169ms, 15,852ms | 35.0 |

Across 20k-45k/s both `off` and `on` drain immediately (`<= 0.03s`). At the **50k/s knee**, `on` cuts `p50` by **2.0x** (`69.1ms` vs `141.3ms`) and `p99` by **2.4x** (`150.8ms` vs `357.6ms`) with zero false rejections, and at 60k/s sustains **16% higher wall throughput** (`39.3k/s` vs `33.8k/s`) before the central sequencer (`78-92` CPU-seconds in 30s) and single-machine load generator saturate. Escrow saves cross-shard shard-to-shard decisions (`49.9% -> 24.4%`), which helps once Shard 0's peer RPC path approaches saturation, but it does not bypass the central sequencer.

**Retry run** (`escrow-idempotency on zipf1.2 drop5 s1`: escrow on, Zipf 1.2, shard0 placement, `--drop-reply-pct 5`, `--retry-window 10s`): 599,898 payments scheduled and 599,898 ok, **31,807 retries**, 30,155 distinct keys seen again and answered as duplicates (`31,807` duplicate occurrences in the log), **0 unknown outcomes**, 0 rejections. **I5 PASS** and **I3 PASS** (4000 balances, 30 slices and 350,653 idempotency keys match the replay). Median latency stayed **8.11ms** (`19,997 ok/s`); the dropped 5% show up at the 2s attempt timeout in `p99` (`2.08s`) and `p99.9` (`4.18s`).

### 2PC fairness sweep (hashed Zipf 1.2, sized hot balances, 50% cross-shard, 500us, fsync on, retries off, 15s, seed 1)

`--twopc-prepare` and `--twopc-policy` select the prepare order. Cross-shard commits are sent to both shards together. `--fsync` defaults to on for the sequencer epoch log and for the 2PC prepare and decision logs. `--twopc-escrow=on` makes a hot debit Prepare reserve funds when the balance minus outstanding reservations covers it. Commit applies the reservation, Abort releases it, and a hot credit does not lock. Non-hot accounts keep strict 2PL. Balance minus reservations stays non-negative.

Every 2PC series saturated at 6k/s, so each stopped there:

| 2PC variant | escrow | 6k ok/s | rejections |
|---|---|---|---|
| sequential, wait-sorted | off | 1077 | none |
| parallel, no-wait | off | 2927 | 44311 lock_conflict |
| parallel, wait-die | off | 573 | none |
| parallel, no-wait | on | 1579 | 25523 lock_conflict |

No-wait is the strongest 2PC variant without escrow. With escrow on, the same policy completes fewer transfers at 6k/s: hot prepares are admitted, and commits then wait behind the shard queue until the 10s attempt timeout and retry. A 200/s check drained for both settings. Escrow on cut lock conflicts from 171 to 11 and raised ok transfers from 2830 to 2990, with p99 91.7ms off and 116ms on.

| rate | sequencer escrow off drain, p99 | sequencer escrow on drain, p99 |
|---|---|---|
| 6k | 0.01s, 14.6ms | 0.01s, 12.0ms |
| 8k | 0.01s, 21.7ms | 0.01s, 12.4ms |
| 10k | 1.33s, 1.29s | 0.01s, 13.1ms |
| 12k | 5.14s, 5.27s | 0.01s, 14.0ms |
| 16k | 12.9s, 12.9s | 0.01s, 21.6ms |

Sequencer escrow-on had one `slice_insufficient` rejection at 6k/s, counted as a false rejection. Every other sequencer point in this table had zero rejections.

### Scope of the claim

On this host, with hashed hot accounts, sized hot balances, Zipf 1.2, 50% cross-shard, 500us delay, retries off, and fsync on, the comparisons at the requested rates are:

- Neither protocol uses escrow: sequencer escrow-off drains 8k/s at p99 21.7ms and is already past p99 100ms at 10k/s. Parallel no-wait 2PC saturates at 6k/s.
- Both use escrow: sequencer escrow-on drains 16k/s at p99 21.6ms. 2PC escrow-on with parallel no-wait saturates at 6k/s.
- Escrow on versus off: sequencer escrow-on holds p99 near 12-22ms through 16k/s, while escrow-off p99 is 1.29s at 10k/s. 2PC escrow-on helps at 200/s, where it removes most lock conflicts, and hurts at 6k/s, where admitted hot prepares leave commits queued.

The earlier scope paragraph below this sweep was measured before 2PC wrote prepare and decision logs. Those 2PC numbers are not the fsync-on comparison.

### Earlier scope, before 2PC durability

With hashed hot accounts, Zipf 1.2, 50% cross-shard and 500us injected delay, sequencer mode with escrow off knees at 10k/s and then serves about 9.1k/s, close to its uniform ceiling, because every shard blocks on cross-shard decisions in log order. Escrow on keeps p50 under 9ms through 12k/s. 2PC, given the same sized hot balances, stays at p50 about 3ms through 8k/s and falls behind at 10k/s. The earlier claim that sequencer mode beats 2PC by several times under hot-account skew was measured with shard0 placement, which put about 93% of cross-shard debits on one shard. Under uniform payers with 500us delay, 2PC still sustains over 18k/s while sequencer mode tops out near 9k/s.

### Measurement caveats

- One host, Apple M5, four shard processes, loopback RPCs. Results are single-machine measurements.
- Simulated per-node fsync is a stand-in for durable log latency. One isolated log on this Mac measured about **3.0ms p50 / 4.1ms p99**, so **1ms sim** is faster than that isolated log and **3ms sim** is closer, still without a shared spindle.
- Network delay is a client-side sleep before each RPC, not a packet delay on the wire.
- A single load generator tops out at the 40k/s offered Calvin points above. Dual loadgen is required to offer 50k/s and higher.
- Windowed ok/s is `ok / duration` and can stay high while wall ok/s (`ok / (duration + drain)`) shows the real service rate. Quote both when a run drains after the scheduling window.
- Sequencer mode fsyncs each epoch to `epochs.log`. The fairness sweep also fsyncs each 2PC prepare and commit decision. `--fsync=off` keeps the writes and skips the wait. `--fsync=sim` models per-node latency without a single shared disk. On this Mac, Go `File.Sync` uses `F_FULLFSYNC`, not plain `fsync`.
- Calvin **wait-account** (per-account `decisionBox` waiting) sustains much higher rates under real fsync than **wait-shard** in phase C; the Milestone 3 fairness table is wait-shard.
- Escrow **static** slices still false-reject about 9.5–11.4% of transfers at 500/s under sim 1ms; **static-periodic** and **on** stay about 0–0.08% (see `sim 1ms e2` rows in `sim-fsync-20261226T013259Z/points.jsonl`).
- `BUG-018`: a clamshell sleep froze one hashed 45k run for about 34 minutes. The awake rerun is the number to use. The harness now aborts a run that exceeds `duration + max-drain + 120s`.

### BUG-014 to BUG-018

- **BUG-014**: sequencer shutdown could log an epoch the shards never received, so I3 replay disagreed with live escrow slices. `Sequencer.Close` now waits for the epoch loop and for shard acks.
- **BUG-015**: idle rebalancing never settled, because a low slice asked again even when nothing was drawing on it. A shard now asks only after a debit and a cooldown.
- **BUG-016**: one outbound worker serialized `ExchangeChecks` RPCs to every peer. Each peer now has its own sender. Uniform capacity rose from about 6k/s to about 9k/s.
- **BUG-017**: the sequencer logged and executed client attempts whose context had already expired. Unsequenced canceled attempts are dropped, and `bench/e2.sh` defaults retries off.
- **BUG-018**: hashed 45k/50k runs lasted about 35 minutes because the host slept, not because `--max-drain` failed. `bench/run.sh` now enforces a wall-clock cap.

## Verification notes

### Stage 0 (deterministic simulation)

Stage 0 is accepted on code evidence. The unreplicated Calvin load path versus main is unchanged except that `loadgen.Run` constructs the retry RNG even when retries are off. That RNG is unused on the headline path. Compiled files that differ from main on the unreplicated Calvin binaries are `internal/durablelog/log.go`, `internal/shard/twopc.go`, `internal/env/clock.go`, `internal/env/env.go`, `internal/env/rand.go`, `internal/epochlog/log.go`, `internal/raftseq/node.go`, `internal/raftstore/store.go`, and `internal/loadgen/loadgen.go`. Of those, only the unused retry RNG in `internal/loadgen/loadgen.go` runs during load. `go test ./...`, E4, and Calvin-only faults passed.

Paired measurement on this laptop was dominated by `mediaanalysisd`, Chrome, and WindowServer (`bench/results/detsim-stage0-aa-20270101T223957Z`). Quiet main runs in that suite were 0.997–0.998 success at about 13 ms p99.

### Later stages

Every later stage runs the functional checks: `go test ./...`, E4, Calvin-only faults, and the checker including ATOMIC.

Performance checks run only when a stage changes code that runs during load on a measured path. Those checks are paired main versus branch, with CPU sampling and `GODEBUG=gctrace=1`. A run is invalid if any outside process stays above 50% CPU for more than 1 s during load. Invalid runs are kept and repeated. Each side gets at most 3 attempts. Only valid pairs are compared. If a cell has fewer than 2 valid pairs, the report lists the raw numbers and does not give a pass/fail verdict.

Stage 1 changes the Raft sequencer, which is on the replicated path only. Its checks are the functional set plus paired replicated sustain at about 90% of the replicated knee: Calvin zipf 24k/s and uniform 22k/s.

Stage 2 changes shard code that runs during load. Its checks are the functional set plus paired sustain at about 90% of the knee: Calvin zipf 83k/s and uniform 70k/s unreplicated, and Calvin zipf 24k/s and uniform 22k/s replicated.

## Deterministic simulation

The Raft sequencer has one step-driven core in `internal/raftseq`. Production keeps today's driver: `tickLoop`, `readyLoop`, `applyLoop`, and a leader that sends while its own persist runs. The simulation driver in `sim/` steps the same core. Production binaries never import `sim/`.

Stage 2 adds the same split for the Calvin epoch stream, shard executor, decision exchange, and replica catch-up. Production keeps today's goroutines: the sequencer `loop`, per-destination outbound workers, the shard executor loop, and catch-up retries. Simulation in `sim/` steps those cores, including a cooperative decision wait so one seed always produces the same trace.

### Stage 1 fix classification

The ten Stage 1 report fixes classify as follows.

| Fix | Class | Why |
|---|---|---|
| Seed Raft election timeouts | (c) simulator | Production still uses `crypto/rand`. The seed is only for replay. |
| Drain bootstrap Ready at `readyLoop` start | (b) new-core | Main used `StartNode`, whose Ready channel delivered bootstrap. |
| Hold the core mutex from Ready until Advance; queue local messages | (b) new-core | Main `raft.Node` serialized Ready. RawNode does not. |
| Apply conf changes after Advance | (b) new-core | The new Ready lock deadlocked `ApplyConfChange`. |
| Sim disk returns voters `[1,2,3]` after recover | (c) simulator | Production `raftstore` still restored empty ConfState; that production bug is BUG-066. |
| Set Applied from HardState commit on restart | (a) production | Main left Applied at 0, so a process restart redelivered committed epochs. BUG-067. |
| Torn crash drops only unsynced writes | (c) simulator | Production `raftstore` already kept fsynced records. |
| `quietLogger.Panicf` panics | (a) production | Main swallowed Raft invariant panics. BUG-068. |
| Lagging-replica prefix rule | (c) harness | A live follower may trail; requiring equal length failed healthy lag. |
| Heal proposes and restarts crashed nodes | (c) harness | Without post-heal proposals, a healthy idle cluster looked like a failed seed. |

BUG-066, empty ConfState on production restart, existed on main and was not one of the ten report fixes. A restarted sequencer came back with no voters. One follower restart could hide that because the other two nodes still formed a majority. Restarting the whole group could not elect.

The lagging-replica prefix rule is state-machine safety: every live node must apply a prefix of the longest committed sequence. It does not hide a disagreement, because any overlapping index must still match. Heal proposing is liveness: after faults stop, the harness offers new epochs and requires a new commit within 500 ticks. An idle healed cluster is not treated as a pass.

### Campaign properties

After each seed the campaign checks:

- Election safety: at most one leader per term.
- Log matching: no two nodes disagree on a committed index.
- Leader completeness: every entry committed in term T or earlier is in a leader of term T or later.
- State machine safety: every live node applies the same sequence, a prefix of the longest.
- Durability: every proposal the leader acknowledged as committed survives crashes and torn writes.
- Fencing: an applied entry keeps the committed term and payload for that index; a deposed leader cannot replace it.
- Liveness: after faults heal, the cluster commits a new epoch within 500 ticks.
- At least one live node, and at least one committed epoch.

### Vendored etcd raft patch

`go.etcd.io/raft/v3` v3.7.0 is vendored at `third_party/raft` so simulation can seed election timeouts. Upstream draws the timeout from a process-wide `crypto/rand` source, which a seed cannot replay. Production never calls `SetElectionRand`, so the default source remains `crypto/rand`.

Exact diff against `go.etcd.io/raft/v3@v3.7.0`:

```diff
--- a/raft.go
+++ b/raft.go
@@ -87,21 +87,50 @@
 var ErrProposalDropped = errors.New("raft proposal dropped")
 
+// ElectionRand is the source used for the randomized election timeout.
+// Production leaves the default crypto source. Simulation installs a
+// seeded source so the same seed elects the same leader.
+type ElectionRand interface {
+	Intn(n int) int
+}
+
+type cryptoElection struct{}
+
+func (cryptoElection) Intn(n int) int {
+	v, _ := rand.Int(rand.Reader, big.NewInt(int64(n)))
+	return int(v.Int64())
+}
+
 // lockedRand is a small wrapper around rand.Rand to provide
 // synchronization among multiple raft groups. Only the methods needed
 // by the code are exposed (e.g. Intn).
 type lockedRand struct {
-	mu sync.Mutex
+	mu  sync.Mutex
+	src ElectionRand
 }
 
 func (r *lockedRand) Intn(n int) int {
 	r.mu.Lock()
-	v, _ := rand.Int(rand.Reader, big.NewInt(int64(n)))
-	r.mu.Unlock()
-	return int(v.Int64())
+	defer r.mu.Unlock()
+	if r.src == nil {
+		r.src = cryptoElection{}
+	}
+	return r.src.Intn(n)
 }
 
 var globalRand = &lockedRand{}
+
+// SetElectionRand replaces the process-wide election RNG. A nil source
+// restores the production crypto source.
+func SetElectionRand(src ElectionRand) {
+	globalRand.mu.Lock()
+	defer globalRand.mu.Unlock()
+	if src == nil {
+		globalRand.src = cryptoElection{}
+		return
+	}
+	globalRand.src = src
+}
```

Run one seed twice and compare traces:

```bash
go test ./sim -count=1 -run TestSameSeedRepeatsTheSameTrace
```

Run the 1,000-seed campaign:

```bash
go test ./sim -count=1 -run TestCampaignThousandSeeds
```

Run the 10,000-seed campaign:

```bash
SIM_CAMPAIGN_10K=1 go test ./sim -count=1 -run TestCampaignTenThousandSeeds
```

A failing seed is written under `sim/testdata/regressions/`.

Run one Calvin seed twice and compare traces:

```bash
go test ./sim -count=1 -run TestCalvinSameSeedRepeatsTheSameTrace
```

Run the 1,000-seed Calvin campaign:

```bash
go test ./sim -count=1 -run TestCalvinCampaignThousandSeeds
```

Run the 10,000-seed Calvin campaign:

```bash
SIM_CALVIN_10K=1 go test ./sim -count=1 -run TestCalvinCampaignTenThousandSeeds
```

After each Calvin seed the campaign checks I1–I6 and ACCOUNTS, no double-applies, every acknowledged payment durable, replica digests and full dumps identical, no unknown outcomes after quiesce, and the Stage 1 Raft properties.

## Checker

After the run drains (or hits the drain bound and the sequencer/coordinators stop):

- **I1**: no negative balances
- **I2**: total cents equal `numShards * accountsPerShard * startingBalance`
- **ACCOUNTS**: dumped account count equals `numShards * accountsPerShard`, with no duplicates
- **I3** (sequencer mode): replay the epoch log on a single-threaded reference ledger with the same routing and the same pure debit, credit and slice steps, then compare balances, escrow slices and idempotency tables with the shard dumps
- **I5** (sequencer mode): scan the log with plain epoch arithmetic. A key that recurs within the dedupe window of an earlier application must have been answered as a duplicate, and a key outside it must not; nothing may apply twice inside the window
- Escrow slices count toward I1 and I2. The report also carries an escrow block: promotes, rebalances, reads, transfers, duplicates, `slice_insufficient` rejections and false rejections (a second replay with escrow off). A false rejection is a `slice_insufficient` rejection that the escrow-off replay accepted at the same log position. Once the two replays diverge their balances differ, so this is an approximate count, not an exact counterfactual

```bash
go run ./cmd/check -addrs 127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053,127.0.0.1:50054 \
  -mode sequencer -epoch-log bench/results/<timestamp>.epochs.log \
  -dedupe-epochs 4000 -hot-balances <csv, if the run used one>
```

### Milestone 4 (raft-failover): faults, replication asymmetry, and cost

**Topology.** Three Raft sequencer replicas and three Calvin shard replicas per shard (`bench/run.sh` with `SHARD_REPLICAS=3`). 2PC runs still use single-copy shards with durable logs; coordinator failover is separate from Calvin replica replication. An epoch is acknowledged only after a majority has it durably in the Raft log. The leader may send heartbeats and appends while it persists its own Ready; followers still persist before they respond. Election timeout is 1s, heartbeat is 10ms, and PreVote is on. CheckQuorum stays off.

**Headline comparison stays unreplicated.** Calvin wait-account versus 2PC on this machine is the unreplicated sim-fsync result in the headline table at the top of this file. The Milestone 3 figures (Calvin **40k/s**, wait-die 2PC **16k/s** Zipf with escrow on and **1k/s** with escrow off) are in the superseded table. The replicated numbers below are a separate measurement.

**Machine.** Apple M5, 10 cores: **4 performance** and **6 efficiency**. CPU samples use 100% = one core. Replicated runs are CPU-bound on this laptop.

**Fault runs at 2k/s.** E4 and the Calvin-only faults below were run at **2k/s**. That rate is the rate those scripts use. These directories do not search for the highest shared rate at which both Calvin and 2PC stay healthy under a leader kill.

**E4 failure comparison.** Zipf 1.2, 50% cross-shard, sim 1ms fsync, 500µs delay, hashed hot placement, **2k/s**, kill the Calvin sequencer leader or 2PC coordinator, client retries on. Twelve runs (Calvin and 2PC × Zipf and uniform × seeds 1–3). The Milestone 4 directory (`bench/results/e4-20261228T160011Z`, commit `2fed12c`, dirty false) drained and passed the checker. Calvin ok p99 on those kill runs was **1.12–1.72s**. 2PC ok p99 was **0.09–0.15s**. Those 2PC numbers were measured with the broken Milestone 4 recovery path. The 2PC-fix rerun (`bench/results/e4-twopc-lean-20261230T161921Z`) drained all 12 runs and passed the checker, including ATOMIC. Calvin ok p99 was **0.99–1.82s**. 2PC ok p99 was **0.072–0.075s**.

**Calvin-only faults** (`bench/results/e4-calvin-20261228T161402Z`, commit `2fed12c`, dirty false). Kill one shard replica and restart it: drained, checker pass, ok p99 **1.45s**. `SIGSTOP` the sequencer leader for 5s: drained, checker pass, ok p99 **2.08s**. These exercises need replicated Calvin shards; they are not comparable to killing a sole 2PC shard process.

**Admission limits, fixed for every run below.** Inbox capacity **1024**, Raft epochs in flight **12**, epochs waiting on shard replies **12**, Raft apply backlog **8**, accepted payments not yet answered **1024**. Over the limit the sequencer rejects immediately with `overloaded`. Rejections count as failures. Goodput is successful payments per second. The load generator treats `overloaded` as retryable and, inside a retry window, backs off with jitter. The sustain and overload runs below used retries off. A 2PC deployment could use the same admission rule; the overload curve here is Calvin only.

The limits were chosen once, before the all-seed sweep, against a 25k/s candidate. At 37.5k/s Zipf seed 1 on that candidate, accepted-payment p99 was **81ms**. The later all-seed Zipf rate is **27k/s**, so 1.5× of the measured rate is **40.5k/s**. The limits were not retuned after that measurement.

**CheckQuorum.** At 43.5k/s, before this admission control, both settings collapsed: CheckQuorum off success **9.9%** (`bench/results/repl-cq-off-20261228T155514Z`), CheckQuorum on success **11.6%** (`bench/results/repl-cq-on-20261228T155849Z`). Both runs are commit `2fed12c`, dirty false. CheckQuorum stayed off.

**Sustained rates after the fixes** (`bench/results/repl-sustain-postfix-20261228T170353Z`, commit `688ad6b`, dirty false). Sim 1ms fsync, 10s, retries off. Sustain bar: drained, drain &lt; 1s, p99 &lt; 100ms, success ≥ 0.99.

| payer | seed 1 | seed 2 | seed 3 | all-seed |
|---|---:|---:|---:|---:|
| Zipf 1.2 | 27k/s | 28k/s | 28k/s | **27k/s** |
| uniform | 26k/s | 24k/s | 24k/s | **24k/s** |

Zipf seed 1 at 27k/s: 26978 ok/s, p99 46.1ms, drain 0.009s, success 0.9994. Seed 2 and seed 3 sustained 28k/s. Seed 1 failed 28k/s (success 0.797, p99 198ms). Uniform seed 1 sustained 26k/s and failed 28k/s. Uniform seeds 2 and 3 sustained 24k/s and failed 26k/s.

Before these fixes, Zipf seed 1 sustained **26k/s** on the pre-pipeline tree (`bench/results/repl-diag-20261226T191600Z`). After pipelining and before the heartbeat and admission fixes, the all-seed Zipf rate was **25k/s** and Zipf seed 1 collapsed at **30k/s** (`bench/results/repl-sustain-clean-20261226T223207Z`: 4483 ok/s, 9 elections). The pre-admission 43.5k/s dual-loadgen run collapsed to success **9.0%** (`bench/results/repl-overload-20261226T232104Z`).

**CPU at 25k/s Zipf seed 1.** Unreplicated sample (`bench/results/repl-diag-cpu-20261228T153459Z/cpu-unrepl-25k.summary`): machine mean **304%**, max **399%**; sequencer peak **95%**; four shards sum of peaks **97%**; loadgen peak **96%**. That unreplicated run was a healthy 25k/s point. Replicated sample from the same directory (`cpu-repl-25k.txt`), ignoring `go build` processes: loadgen peak **203%**; three sequencers sum of peaks **600%** (310%, 178%, 112%); twelve shard replicas sum of peaks **939%**. The replicated 25k/s sample comes from the collapsed diagnosis run (4312 ok/s, success 0.22). Those per-process peaks add up past the 10 cores, which is why replicated runs are CPU-bound on this laptop. The later 30s overload samples show the same shape: twelve shard replicas sum of peaks about **830–910%**, leader sequencer about **105–146%**, and two load generators about **110–180%**.

On the sustained Zipf seed 1 run at 27k/s, process CPU time over the run was about **9.8s** on the leader sequencer, **1.7s** on each follower, and about **5s** on each of the twelve shard replicas.

**Overload curve, Zipf, dual load generators, 30s, seeds 1–3** (`bench/results/repl-overload-30s-20261228T175603Z`, commit `6b1e8de`, dirty false). Offered rates are 1.0×, 1.25×, 1.5×, and 2.0× of the 27k/s all-seed Zipf rate. Each seed used hot balances from that seed and two load generators with seeds `n` and `n+1`. Retries were off. Admission limits were unchanged. Goodput is combined successful payments divided by the 30s window. p50 and p99 are the worse of the two generators' successful-payment latencies. Each cell is the mean across seeds, with the seed range in parentheses. Every run elected one leader at startup and recorded no later election.

| offered | goodput ok/s | success | ok p50 | ok p99 | leader changes after startup |
|---|---:|---:|---:|---:|---:|
| 27.0k/s (1.0×) | 15658 (13243–17432) | 57.9% (49.0–64.5%) | 17.9ms (15.7–20.5) | 1025ms (746–1422) | 0 |
| 33.75k/s (1.25×) | 13752 (10615–16305) | 40.7% (31.4–48.2%) | 32.5ms (30.0–34.2) | 1395ms (1098–1619) | 0 |
| 40.5k/s (1.5×) | 11985 (8431–16988) | 29.6% (20.8–41.9%) | 40.2ms (38.3–43.5) | 1306ms (922–1677) | 0 |
| 54.0k/s (2.0×) | 12663 (10448–16422) | 23.4% (19.3–30.4%) | 49.8ms (47.3–52.2) | 1296ms (1159–1375) | 0 |

**1.0× with two load generators.** At 1.0× (27k/s) with two load generators, mean success was **57.9%** and goodput was about **15.7k ok/s**, below the single-generator sustained result. All failures were `overloaded` rejections. The most likely cause is that the second generator takes CPU from a cluster that is already CPU-bound on this laptop (**4 performance** and **6 efficiency** cores), so capacity in that setup is lower than 27k/s.

**Overload goodput is a laptop CPU measurement.** The overload goodput numbers are limited by the laptop's CPU and do not measure the protocol's overload behavior. Goodput retention under overload is not claimed. Measuring it needs separate machines for the cluster and the load generators.

**What is claimed.** Zero leader changes after startup at every load up to 2.0× across 12 runs (pre-fix: elections through term 11, about 9% success), and zero unknown outcomes or timeouts: every failed payment got an explicit `overloaded` rejection.

**Before/after at 1.5×.** Pre-fix dual-loadgen overload at 43.5k/s: success **9.0%**, elections through **term 11** (`bench/results/repl-overload-20261226T232104Z`). Post-fix 30s 1.5× of 27k/s, offered 40.5k/s: mean success **29.6%** (20.8–41.9%), mean goodput **11985 ok/s**, **0** leader changes after startup.

**Goodput is not monotonic.** Mean goodput falls from 15658 ok/s at 1.0× to 11985 ok/s at 1.5×, then rises to 12663 ok/s at 2.0×. Success does fall at every step. Every failed payment on these 12 runs was an `overloaded` rejection. Unknown outcomes and retries were zero. Leader changes after startup were zero. CPU stayed high on every rate; the 1.5× seed with the highest sequencer peak also had the highest 1.5× goodput. Once the admission caps fill, extra offered load is rejected, so goodput tracks accepted completions. From 1.5× to 2.0×, success fell from 29.6% to 23.4% while offered rate rose by 1.33×, and mean goodput ticked up. Seed ranges overlap widely. Many 30s timelines start near the offered rate and then spend multi-second windows completing almost only rejections. The limits were left unchanged.

**10s seed-1 pilot, labeled as such.** The earlier 10s Zipf seed 1 dual runs on commit `688ad6b`, dirty false, are a pilot. Goodput is combined ok / 10s.

| offered | goodput ok/s | success | ok p50 | ok p99 | leader changes after startup |
|---|---:|---:|---:|---:|---:|
| 27.0k/s (1.0×) | 26215 | 97.0% | 14.7ms | 87.9ms | 0 |
| 33.75k/s (1.25×) | 23699 | 70.0% | 31.7ms | 466ms | 0 |
| 40.5k/s (1.5×) | 20453 | 50.4% | 36.9ms | 725ms | 0 |
| 54.0k/s (2.0×) | 28809 | 53.3% | 43.9ms | 132ms | 0 |

Pilot directories: `bench/results/repl-overload-postfix-27000-20261228T174051Z`, `bench/results/repl-overload-postfix-33750-20261228T173546Z`, `bench/results/repl-overload-postfix-40500-20261228T173720Z`, `bench/results/repl-overload-postfix-54000-20261228T173904Z`. The 10s 1.0× pilot success was 97.0%. The 30s curve is the reported overload result.

**The overload result on this laptop.** On the 30s three-seed curve, mean goodput at **1.5×** is **11985 ok/s** and at **2.0×** is **12663 ok/s**. Those goodput figures are limited by the laptop's CPU. The claimed overload result is zero leader changes after startup on all 12 runs, and an explicit `overloaded` rejection for every failed payment. The limits were left unchanged.

**Unfair comparison, labeled as such.** Replicated Calvin all-seed rates are **27k/s** Zipf and **24k/s** uniform. Unreplicated wait-die 2PC with escrow sustained **18k/s** Zipf and **26k/s** uniform on the remasured sim 1ms sweep. That comparison favors Calvin's replication cost being ignored on the 2PC side, and it is not the headline Calvin-versus-2PC result. The headline comparison remains unreplicated on both sides.

### 2PC regression in Milestone 4

`daf4b3d` broke the 2PC path that Milestone 3 had sustained. It forced a prepare record before every cross-shard prepare and a forced ack after every commit. Prepared-lock inquiry asked coordinators in address order and treated the first `"unknown"` as final, so a live abort could never be resolved. Recovery presumed-aborted prepares owned by the other coordinator. The I5 failures on the seed-3 bisect runs were a checker false positive: a cross-shard commit writes the same client key on both participants, and I5 counted that key once across every shard (BUG-050). The regression showed up first as a fairness and low-load check against the Milestone 3 headline, then the Zipf 16k seed-3 bisect from `ed6de06` to `af02760` named `daf4b3d` as the first bad commit. The Milestone 3 headline 2PC numbers are reproduced on the 2PC fix branch in `bench/results/twopc-lean-headline-20261230T162923Z`.

### 2PC lean recovery

Coordinator recovery on main since Milestone 4 (`daf4b3d`) forced a prepare record before every cross-shard prepare and a forced ack after every commit, and it added prepared-lock inquiry. Presumed abort keeps the commit decision durable and does not need those extra forced writes. Recovery now presumed-aborts only transactions tagged with this coordinator's id. Inquiry asks the owning coordinator. A live abort is recorded before Abort is sent. The checker pairs every cross-shard debit with its credit (`ATOMIC`).

The Zipf 16k seed-3 bisect from `ed6de06` to `af02760` found first bad commit `daf4b3d` (`2pc: recover coordinators and make retries idempotent`). That commit added recovery, QueryTxn, inquiry, and idempotent retries. It did not put Commit/Abort on the Prepare queue; that queue was already shared on Milestone 3.

Headline wait-die 2PC with escrow, sim 1ms fsync, 15s, single pass (`bench/results/twopc-lean-headline-20261230T162923Z`). All six points drained, success 1, checker pass including ATOMIC. p99 is milliseconds.

| workload | seed | Milestone 3 p99 | fixed 2PC p99 |
|---|---:|---:|---:|
| Zipf 16k/s | 1 | 49.57 | 20.93 |
| Zipf 16k/s | 2 | 24.56 | 21.10 |
| Zipf 16k/s | 3 | 26.29 | 25.98 |
| uniform 20k/s | 1 | 17.50 | 39.39 |
| uniform 20k/s | 2 | 19.60 | 16.59 |
| uniform 20k/s | 3 | 45.86 | 16.09 |

E4 at 2k/s with coordinator kill (`bench/results/e4-twopc-lean-20261230T161921Z`) drained all 12 runs and passed the checker. Milestone 4 E4 2PC numbers and adaptive-epochs 2PC low-load numbers used the affected recovery path. See BUG-043 through BUG-050.

Those headline 16k/s and 20k/s points were measured on Milestone 3 code, before the Milestone 4 recovery bug and before the 2PC dedupe bug on this branch. The knee reproduction on current code (`bench/results/m5-2pc-knee-20261231T041239Z`, commit `565656c`, dirty false) still passes Zipf 16k/s and uniform 20k/s on all three seeds.


```bash
./bench/e4.sh    # Calvin + 2PC leader/coordinator kill at 2k/s; OUT under bench/results/e4-*
PHASE=calvin-faults ./bench/e4.sh   # replica kill and SIGSTOP leader
```


### Milestone 5 (adaptive-epochs): low-load latency

**Measurement corrections.** On this branch, 2PC reused Calvin's `DefaultDedupeEpochs` after that constant rose from 4000 to 20000, and `recordKey` scanned the whole key map on every commit. That slowed 2PC. It was found by tracing prepared-lock holds and a Zipf seed 2 crossover against `4ddebb9`, and it was fixed in `c5fea10`. 2PC now remembers a key for 20s of wall time, independent of Calvin's epoch length.

Milestone 3's 2PC also had that O(n) key scan, with the smaller 4000-commit window. The headline table at the top of this file is the remasurement on current main after that fix. Milestone 3 also reported Calvin Zipf at the single load generator's 40k/s cap; the remasurement stepped Calvin up until a seed failed, and one generator offered every rate that ran.

**Low-load latency, adaptive Calvin against 2PC.** Adaptive Calvin numbers stay as measured on `0145007` (`bench/results/m5-adaptive-lowload-20261229T175329Z`, dirty false, 10s). After the high-load close rule, the same 18 points were rerun on `e7d38d9` (`bench/results/hysteresis-lowload-20270101T032555Z`, dirty false, 10s). No rerun was more than 10% slower than the earlier adaptive p50 or p99. Zipf 5k/s seed 1 p99 was 5.32ms versus 6.03ms, and uniform 10k/s seed 1 p99 was 6.71ms versus 9.82ms, both faster by more than 10%. 2PC was rerun on current code (`bench/results/m5-2pc-knee-20261231T041239Z`, commit `565656c`, dirty false) with the Milestone 3 headline config: parallel wait-die, escrow on, wait-account, hashed Zipf 1.2 or uniform, 50% cross-shard, 500µs delay, sim 1ms fsync, retries off, 15s, max-drain 20s, seeds 1–3, single pass. Latencies are successful-payment p50/p99 in milliseconds. Every 2PC run drained and passed the checker, including ATOMIC.

| payer | rate | seed | adaptive Calvin p50/p99 | 2PC p50/p99 |
|---|---:|---:|---:|---:|
| Zipf | 1k/s | 1 | 3.81 / 5.88 | 4.43 / 7.71 |
| Zipf | 1k/s | 2 | 3.87 / 6.01 | 4.43 / 7.64 |
| Zipf | 1k/s | 3 | 3.82 / 5.79 | 4.50 / 7.71 |
| Zipf | 5k/s | 1 | 3.69 / 6.03 | 4.92 / 10.31 |
| Zipf | 5k/s | 2 | 3.66 / 5.68 | 4.82 / 10.28 |
| Zipf | 5k/s | 3 | 3.62 / 5.33 | 4.82 / 9.96 |
| Zipf | 10k/s | 1 | 4.12 / 6.92 | 5.36 / 11.95 |
| Zipf | 10k/s | 2 | 4.16 / 7.06 | 5.39 / 12.24 |
| Zipf | 10k/s | 3 | 4.07 / 6.67 | 5.37 / 11.93 |
| uniform | 1k/s | 1 | 3.85 / 5.73 | 4.46 / 7.58 |
| uniform | 1k/s | 2 | 3.88 / 6.27 | 4.48 / 7.67 |
| uniform | 1k/s | 3 | 3.87 / 5.76 | 4.25 / 7.62 |
| uniform | 5k/s | 1 | 3.66 / 5.47 | 4.79 / 7.99 |
| uniform | 5k/s | 2 | 3.68 / 5.47 | 4.79 / 7.93 |
| uniform | 5k/s | 3 | 3.66 / 5.43 | 4.68 / 7.92 |
| uniform | 10k/s | 1 | 4.19 / 9.82 | 5.16 / 10.89 |
| uniform | 10k/s | 2 | 4.05 / 6.69 | 5.17 / 10.92 |
| uniform | 10k/s | 3 | 4.04 / 6.61 | 5.15 / 10.98 |

At 1k/s the three-seed mean p50 is 3.83ms Zipf and 3.87ms uniform for adaptive Calvin, and 4.46ms Zipf and 4.39ms uniform for 2PC. Adaptive Calvin p50 and p99 stay below 2PC at every one of these 18 points.

**Knee reproduction, wait-die 2PC with escrow** (`bench/results/m5-2pc-knee-20261231T041239Z`, commit `565656c`, dirty false). Same headline config, 15s, seeds 1–3, single pass. Every listed point drained, drain < 1s, p99 < 100ms, success 1, checker pass including ATOMIC.

| payer | rate | seed 1 p99 | seed 2 p99 | seed 3 p99 |
|---|---:|---:|---:|---:|
| Zipf | 14k/s | 15.50 | 15.34 | 15.02 |
| Zipf | 16k/s | 16.70 | 16.69 | 16.53 |
| Zipf | 18k/s | 21.93 | 20.73 | 20.32 |
| uniform | 18k/s | 12.36 | 12.44 | 12.34 |
| uniform | 20k/s | 12.89 | 12.94 | 13.41 |
| uniform | 22k/s | 13.79 | 13.70 | 13.65 |

The highest rate all seeds pass in this grid is 18k/s Zipf and 22k/s uniform. Milestone 3's highest all-seed rates were 16k/s Zipf and 20k/s uniform. Those Milestone 3 rates still pass on current code.

The earlier 2PC low-load directories `bench/results/m5-2pc-lowload-20261229T175329Z` and `bench/results/m5-2pc-m3cfg-20261230T010134Z` were measured with the broken 2PC path from Milestone 4. The merged-tree low-load directory `bench/results/m5-2pc-fixed-20261230T190436Z` was measured with the 20000-entry scan.

**Close rule.** The sequencer closes an epoch when the batch reaches `offered rate × 5ms` (and that target is at least 2), when no Submit has arrived for 200µs, or when the epoch has been open for 5ms. Above 15k offered arrivals per second the idle gap grows to 2ms, so a short pause under load does not split the batch. A close never happens sooner than the simulated fsync latency, or 1ms when that latency is unset. Admission limits are 1024 queued payments, 1024 outstanding payments, 60ms of in-flight epoch work, and 40ms of apply backlog. At 5ms epochs those time windows are 12 epochs in flight and 8 epochs of apply backlog, the Milestone 4 values. The dedupe window is 20s of logged time.

**Baseline, fixed 5ms epochs** (`bench/results/m5-baseline-20261228T185656Z`, commit `6e873dc`, dirty false). Unreplicated, sim 1ms fsync, wait-account, hashed Zipf 1.2 or uniform, 50% cross-shard, 500µs delay, retries off, 10s. Latencies are successful-payment p50/p99 in milliseconds. 2PC is parallel wait-die with escrow on. Those 2PC baseline numbers were measured before the Milestone 4 recovery path.

| payer | rate | seed | Calvin fixed p50/p99 | 2PC p50/p99 |
|---|---:|---:|---:|---:|
| Zipf | 1k/s | 1 | 6.16 / 9.94 | 5.20 / 11.02 |
| Zipf | 1k/s | 2 | 5.98 / 9.57 | 6.22 / 11.41 |
| Zipf | 1k/s | 3 | 6.21 / 9.49 | 4.68 / 10.98 |
| Zipf | 5k/s | 1 | 5.21 / 7.77 | 10.30 / 204.54 |
| Zipf | 5k/s | 2 | 5.18 / 7.79 | 10.29 / 196.99 |
| Zipf | 5k/s | 3 | 5.18 / 7.74 | 10.81 / 285.69 |
| Zipf | 10k/s | 1 | 5.29 / 7.98 | 180.74 / 13901.82 |
| Zipf | 10k/s | 2 | 5.29 / 7.85 | 235.13 / 14639.10 |
| Zipf | 10k/s | 3 | 5.29 / 7.85 | 274.69 / 12738.56 |
| uniform | 1k/s | 1 | 6.19 / 9.77 | 6.39 / 12.86 |
| uniform | 1k/s | 2 | 6.18 / 9.49 | 6.40 / 10.51 |
| uniform | 1k/s | 3 | 6.01 / 9.69 | 5.24 / 11.02 |
| uniform | 5k/s | 1 | 5.18 / 7.71 | 9.97 / 134.14 |
| uniform | 5k/s | 2 | 5.17 / 7.71 | 9.99 / 141.95 |
| uniform | 5k/s | 3 | 5.17 / 7.72 | 9.90 / 114.75 |
| uniform | 10k/s | 1 | 5.28 / 7.87 | 93.06 / 2445.31 |
| uniform | 10k/s | 2 | 5.37 / 8.11 | 194.18 / 4317.18 |
| uniform | 10k/s | 3 | 5.29 / 7.85 | 44.35 / 1232.89 |

At 1k/s the three-seed mean Calvin p50 was 6.12ms Zipf and 6.13ms uniform. 2PC mean p50 was 5.37ms Zipf and 6.01ms uniform. Zipf seeds 1 and 3, and uniform seed 3, had a lower 2PC p50. Every 2PC p99 at 1k/s was higher than Calvin. Zipf 10k/s 2PC runs saturated and did not drain. Uniform 10k/s 2PC drained, with p99 from 1.23s to 4.32s.

**Adaptive Calvin, same low-load points** (`bench/results/m5-adaptive-lowload-20261229T175329Z`, commit `0145007`, dirty false). Every run drained, success 1, checker pass. These are the numbers kept after the 2PC merge.

| payer | rate | seed 1 p50/p99 | seed 2 p50/p99 | seed 3 p50/p99 |
|---|---:|---:|---:|---:|
| Zipf | 1k/s | 3.81 / 5.88 | 3.87 / 6.01 | 3.82 / 5.79 |
| Zipf | 5k/s | 3.69 / 6.03 | 3.66 / 5.68 | 3.62 / 5.33 |
| Zipf | 10k/s | 4.12 / 6.92 | 4.16 / 7.06 | 4.07 / 6.67 |
| uniform | 1k/s | 3.85 / 5.73 | 3.88 / 6.27 | 3.87 / 5.76 |
| uniform | 5k/s | 3.66 / 5.47 | 3.68 / 5.47 | 3.66 / 5.43 |
| uniform | 10k/s | 4.19 / 9.82 | 4.05 / 6.69 | 4.04 / 6.61 |

Adaptive Calvin p50 and p99 are below fixed-epoch Calvin at every one of these 18 points, and below the current 2PC numbers in the table above. At 1k/s the mean p50 is 3.83ms Zipf and 3.87ms uniform.

**Unreplicated sustained rate.** Sustain bar: drained, drain < 1s, p99 < 100ms, success ≥ 0.99. Fixed 5ms epochs on `main` (`bench/results/m5-fixed-sustain-20261228T222208Z`, commit `6e873dc`, dirty false) sustained 40k/s on every seed for Zipf and uniform. Adaptive epochs (`bench/results/m5-adaptive-sustain-20261228T214554Z`, commit `57e7471`, dirty false) also sustained 40k/s on every seed. 40k/s is the single load-generator rate used here. Adaptive ok/s stayed within 0.1% of the fixed-epoch ok/s on every seed, inside the 5% floor.

| payer | seed | fixed ok/s | fixed p99 | adaptive ok/s | adaptive p99 |
|---|---:|---:|---:|---:|---:|
| Zipf | 1 | 39975.7 | 9.46ms | 39975.9 | 9.52ms |
| Zipf | 2 | 40115.5 | 9.38ms | 40115.5 | 9.55ms |
| Zipf | 3 | 40034.3 | 9.35ms | 40034.3 | 9.48ms |
| uniform | 1 | 40010.0 | 9.71ms | 40010.2 | 9.86ms |
| uniform | 2 | 40039.8 | 10.29ms | 40043.4 | 9.80ms |
| uniform | 3 | 39991.7 | 9.77ms | 39991.5 | 9.83ms |

**Replicated sustained rate** (`bench/results/m5-repl-sustain-20261228T215101Z`, commit `57e7471`, dirty false). The milestone 4 all-seed rates still pass: Zipf 27k/s and uniform 24k/s, seeds 1–3, 10s, retries off.

Recheck after the time-based dedupe and admission change, dirty tree on `22437a8`. Suite `bench/results/m5-repl-sustain-20261229T004129Z` passed uniform seeds 1 and 3. Zipf seeds 1–3 missed at success 0.9844, 0.9866, and 0.9874. Uniform seed 2 missed at success 0.9803. Each missed seed later passed the sustain bar on a cooled recheck: Zipf seed 1 `bench/results/m5-repl-sustain-recheck-20261229T013018Z` at 26786.9 ok/s, p99 58.0ms, success 0.9923; uniform seed 2 in the same directory at 23829.7 ok/s, p99 55.1ms, success 0.9948; Zipf seeds 2 and 3 `bench/results/m5-repl-sustain-recheck-20261229T020039Z` at 26880.4 ok/s, p99 59.6ms, success 0.9928 and 27038.0 ok/s, p99 44.6ms, success 0.9990. An earlier recheck of Zipf seeds 2 and 3 in `bench/results/m5-repl-sustain-recheck-20261229T013018Z` collapsed to success 0.5676 and 0.1118. Earlier dirty-tree suites `bench/results/m5-repl-sustain-20261228T233842Z` and `bench/results/m5-repl-sustain-20261228T232038Z` each missed one Zipf seed; those seeds later passed on isolated rechecks.

| payer | rate | seed | ok/s | p99 | success | overloaded |
|---|---:|---:|---:|---:|---:|---:|
| Zipf | 27k/s | 1 | 26950.3 | 47.6ms | 0.9983 | 455 |
| Zipf | 27k/s | 2 | 26997.9 | 43.2ms | 0.9969 | 826 |
| Zipf | 27k/s | 3 | 27064.9 | 32.4ms | 1.0000 | 0 |
| uniform | 24k/s | 1 | 23871.6 | 60.2ms | 0.9949 | 1229 |
| uniform | 24k/s | 2 | 23950.1 | 42.5ms | 0.9987 | 305 |
| uniform | 24k/s | 3 | 24037.8 | 39.4ms | 0.9997 | 62 |

**E4 and the failover tradeoff.** 2PC code changed, so E4 was rerun (`bench/results/e4-adaptive-dedupe-20261231T053712Z`, commit `565656c`, dirty false). All 12 runs drained and passed the checker. Every 2PC run also passed ATOMIC. 2PC ok p99 was 0.072–0.075s. Calvin ok p99 on the kill runs was 0.89–2.03s. Calvin-only faults stay as measured on `4702c75` (`bench/results/e4-calvin-adaptive-merge-20261230T190332Z`): shard-replica kill ok p99 9.92ms, stop-leader for 5s ok p99 2078.72ms.

E4 was rerun after the high-load close rule (`bench/results/e4-hysteresis-20270101T125411Z`, commit `a3e20b8`, dirty false). All 12 runs drained and passed the checker. Every 2PC run also passed ATOMIC. 2PC ok p99 was 0.073–0.076s. Calvin ok p99 on the kill runs was 1.00–2.11s. Calvin-only faults (`bench/results/e4-calvin-hysteresis-20270101T131456Z`, commit `a3e20b8`, dirty false) drained and passed the checker: shard-replica kill ok p99 9.24ms, stop-leader for 5s ok p99 2077.70ms.

Calvin pays the Milestone 4 election timeout of 1s when the sequencer leader is killed: the kill-run p99 sits near that timeout, and a 5s `SIGSTOP` of the leader raises p99 to about 2.08s. 2PC coordinator restart stays near 72ms on the same 2k/s kill suite. Adaptive Calvin is faster at low load with no fault; replicated Calvin failover waits for that 1s election.

Earlier E4 directories `bench/results/m5-e4-20261228T220205Z`, `bench/results/m5-e4-20261229T001952Z`, and `bench/results/m5-e4-20261229T144003Z` measured 2PC on the broken Milestone 4 recovery path.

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
| `cmd/hotbalances` | Hot-account starting-balance sizing |
| `check` | Invariants, log replay, I3 and I5, false-rejection counting |
| `internal/exec` | Pure apply / debit / credit, slice steps, applied-key table and 2PC locks |
| `internal/escrow` | Escrow table and the slice-choice routing rule |
| `internal/shard` | Direct executor, epoch engine, 2PC shard handlers |
| `internal/sequencer` | Epoch batching and log-before-send |
| `internal/coordinator` | Same-shard fast path and cross-shard 2PC |
| `internal/rpcdelay` | Client delay interceptor |
| `internal/shardmap` | FNV account → shard mapping |
| `bench/run.sh` | Local 4-shard benchmark driver |
| `bench/e2.sh`, `bench/retry_run.sh` | Escrow sweep and dropped-reply retry run |

See `BUGLOG.md` for incident notes.
