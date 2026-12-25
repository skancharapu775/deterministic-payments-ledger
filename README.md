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

In sequencer mode a payment can be retried safely (see [Idempotent retries](#idempotent-retries)) and hot accounts can be split into slices (see [Escrow for hot accounts](#escrow-for-hot-accounts)). 2PC mode is unchanged by both.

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

  The table above was measured before `BUG-016` (per-peer outbound `ExchangeChecks` workers). With `BUG-016` fixed, sequencer mode with `escrow=off` sustains **50k/s** at Zipf 1.2 (`drain 0.25s`, `p99 358ms`; `0.01s` drain and `p99 36ms` at `40k/s`), raising the Zipf 1.2 ratio over 2PC (`8k/s`) to **6.2x** (`45k/s` vs `7k/s` under `p99 < 100ms`). At 50k/s+ the sequencer (`~49-92` CPU-seconds in 30s) and single-process load generator become the bottleneck.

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
- **Expiry is by epoch number, never by clock.** A key applied in epoch `e` is remembered through epoch `e + window` inclusive and is gone in `e + window + 1`. Every replica of the log therefore agrees on exactly which keys exist at every point, and the checker can replay it.
- **The window rule:** `window_epochs > retry_window / epoch_length`. A retry reaches the sequencer at most `retry_window` after the original, and at most one epoch closes per `epoch_length`, so it lands within `ceil(retry_window / epoch_length)` epochs of the original. `exec.MinDedupeEpochs` adds a 50% margin for epochs that close early when a batch fills: `ceil(rw/el) * 1.5 + 1`. The load generator refuses to start with a smaller `--dedupe-epochs`. The default is 4000 epochs (20s at 5ms epochs), twice the default 10s retry window. A window below the rule can let a late retry apply twice; checker invariant I5 exists to catch that.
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

`cmd/hotbalances` prints the list; `bench/run.sh` computes it whenever `HOT_ACCOUNTS > 0` and gives it to the shards and the checker as `--hot-balances`. The same balances are used in every escrow mode, `off` included. An account sized this way is solvent in aggregate, so a rejection under escrow comes from slicing, not from the account running dry. Because the hottest account pays out only 1.2x what it is expected to, a uniform payer gives each hot account just 9,090 cents.

### Running E2

```bash
./bench/e2.sh                        # 5 payer settings x 4 escrow modes, 20k/s, 30s, retries off
ONLY=zipf1.2 ./bench/e2.sh           # one payer setting
./bench/retry_run.sh                 # escrow on, Zipf 1.2, 5% of replies dropped (retries on)
RATE=6000 ONLY=uniform LABEL_SUFFIX=" 6k" ./bench/e2.sh
```

Per-run knobs for `bench/run.sh`: `ESCROW`, `HOT_ACCOUNTS`, `ESCROW_SLICES`, `REBALANCE_THRESHOLD`, `REBALANCE_EVERY_EPOCHS`, `DEDUPE_EPOCHS`, `RETRY_WINDOW`, `ATTEMPT_TIMEOUT`, `DROP_REPLY_PCT`, `HOT_BALANCES` (computed when unset). `bench/e2.sh` defaults `RETRY_WINDOW=0s` so capacity and skew runs are not distorted by client retry amplification. Each result JSON records all knobs plus per-process CPU seconds (`cpu_seconds`, whole-run totals from `ps`).

### Milestone 3 findings (Apple M5, 4 shards, sequencer, 50% cross-shard, 500us delay, 20k/s, 30s, retries off, K=10 hot accounts)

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
- **Why uniform collapses past ~9k/s while Zipf sustains 50k/s.** Under Zipf, `loadgen` assigns hot ranks `0..999` to Shard 0 (`93.5%` of cross-shard debits at Zipf 1.2), so decisions flow mostly one way (`Shard 0 -> Shards 1..3`) in large batches (`8.3` decisions/RPC) and Shards 1-3 find `86%` of incoming decisions already buffered. Under uniform payers, cross-shard debits split `25%` per shard across all 12 directed pairs; because `Engine.ApplyEpoch` applies each epoch strictly in index order and blocks at `decisionBox.wait` before advancing (`flush-before-wait`), shards repeatedly wait on peers that are themselves blocked at earlier indices (`~1.3` decisions/batch, `~1` sequential `500us` RPC hop per `5.7` payments). That caps uniform wall service rate at **~8.5-9.1k/s** (`40-42s` drain on a 30s 20k/s window; note `ok / duration` reports `20,008/s` only because `loadgen` divides total drained `ok` by the 30s scheduling window). In the original `1bda2d0` E2 table, `RETRY_WINDOW=10s` (`ATTEMPT_TIMEOUT=2s`) plus `BUG-017` turned that `~6k/s` pre-fix overload into `540-561 ok/s` (`0.97-1.15M` retries and `~583k` `outcome_unknown`). Escrow `on` does not help uniform because `K=10` hot accounts cover only `10 / 4,000 = 0.25%` of payers.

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

### Escrow capacity sweep (Zipf 1.2, 50% cross-shard, 500us delay, 30s, retries off, seed 1)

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

**Retry run** (`escrow-idempotency on zipf1.2 drop5 s1`: escrow on, Zipf 1.2, `--drop-reply-pct 5`, `--retry-window 10s`): 599,898 payments scheduled and 599,898 ok, **31,807 retries**, 30,155 distinct keys seen again and answered as duplicates (`31,807` duplicate occurrences in the log), **0 unknown outcomes**, 0 rejections. **I5 PASS** and **I3 PASS** (4000 balances, 30 slices and 350,653 idempotency keys match the replay). Median latency stayed **8.11ms** (`19,997 ok/s`); the dropped 5% show up at the 2s attempt timeout in `p99` (`2.08s`) and `p99.9` (`4.18s`).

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
