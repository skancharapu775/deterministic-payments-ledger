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

  The sequencer sustains 35k/s and 2PC sustains 8k/s, about **4.4x**. With a stricter bar of p99 under 100ms, it is 25k/s against 7k/s, about 3.6x. At low load 2PC has lower latency, because the sequencer always pays the epoch wait. At 40k/s and above the single load generator falls behind its own schedule (it sent about 31k/s at 40k and 47k/s at 80k), so those points partly measure the client.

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
./bench/e2.sh                        # 5 payer settings x 4 escrow modes, 20k/s, 30s, seed 1
ONLY=zipf1.2 ./bench/e2.sh           # one payer setting
./bench/retry_run.sh                 # escrow on, Zipf 1.2, 5% of replies dropped
RATE=6000 ONLY=uniform LABEL_SUFFIX=" 6k" ./bench/e2.sh
```

Per-run knobs for `bench/run.sh`: `ESCROW`, `HOT_ACCOUNTS`, `ESCROW_SLICES`, `REBALANCE_THRESHOLD`, `REBALANCE_EVERY_EPOCHS`, `DEDUPE_EPOCHS`, `RETRY_WINDOW`, `ATTEMPT_TIMEOUT`, `DROP_REPLY_PCT`, `HOT_BALANCES` (computed when unset). Each result JSON records them, plus per-process CPU seconds (`cpu_seconds`, whole-run totals from `ps`).

### Milestone 3 findings (Apple M5, 4 shards, sequencer, 50% cross-shard, 500us delay, 20k/s, 30s, seed 1, K=10 hot accounts)

All 25 runs below passed I1, I2, ACCOUNTS, I3 and I5. Latency columns are all-response percentiles. "False rejections" is the share of applied transfers rejected as `slice_insufficient` that the same log replayed with escrow off would have accepted. Raw results are in `bench/results/index.csv` (labels `escrow-idempotency <mode> <payer>`).

| payer | escrow | ok/s | p50 ms | p99 ms | p99.9 ms | false rejections | rebalances/s | drain s | checker |
|---|---|---|---|---|---|---|---|---|---|
| uniform | off | 561 | 13,861 | 28,082 | 30,065 | 0.00% | 0 | 18.4 | PASS |
| uniform | static | 552 | 13,812 | 25,706 | 27,804 | 0.00% | 0 | 14.7 | PASS |
| uniform | static-periodic | 547 | 12,845 | 24,199 | 26,624 | 0.00% | 18 | 12.7 | PASS |
| uniform | on | 540 | 14,819 | 27,116 | 29,131 | 0.00% | 0 | 16.5 | PASS |
| zipf1.1 | off | 20,002 | 574 | 758 | 794 | 0.00% | 0 | 0.7 | PASS |
| zipf1.1 | static | 18,385 | 13.4 | 77.2 | 92.3 | 8.08% | 0 | 0.0 | PASS |
| zipf1.1 | static-periodic | 20,002 | 500 | 573 | 584 | 0.00% | 268 | 0.6 | PASS |
| zipf1.1 | on | 20,002 | 14.5 | 74.0 | 85.6 | 0.00% | 97 | 0.1 | PASS |
| zipf1.2 | off | 19,997 | 9.3 | 19.3 | 25.0 | 0.00% | 0 | 0.0 | PASS |
| zipf1.2 | static | 17,967 | 8.6 | 16.1 | 27.2 | 10.15% | 0 | 0.0 | PASS |
| zipf1.2 | static-periodic | 19,997 | 10.8 | 36.2 | 55.0 | 0.00% | 298 | 0.0 | PASS |
| zipf1.2 | on | 19,997 | 8.8 | 17.9 | 54.6 | 0.00% | 125 | 0.0 | PASS |
| zipf1.5 | off | 19,999 | 7.0 | 11.4 | 14.0 | 0.00% | 0 | 0.0 | PASS |
| zipf1.5 | static | 16,969 | 7.2 | 11.8 | 16.6 | 15.15% | 0 | 0.0 | PASS |
| zipf1.5 | static-periodic | 19,999 | 7.5 | 31.0 | 33.8 | 0.00% | 298 | 0.0 | PASS |
| zipf1.5 | on | 19,999 | 7.1 | 11.9 | 24.2 | 0.00% | 125 | 0.0 | PASS |
| zipf2.0 | off | 20,000 | 6.7 | 9.8 | 18.4 | 0.00% | 0 | 0.0 | PASS |
| zipf2.0 | static | 16,290 | 6.6 | 10.1 | 14.4 | 18.55% | 0 | 0.0 | PASS |
| zipf2.0 | static-periodic | 20,000 | 7.2 | 31.5 | 36.4 | 0.00% | 298 | 0.0 | PASS |
| zipf2.0 | on | 20,000 | 6.7 | 10.4 | 18.1 | 0.00% | 116 | 0.0 | PASS |

Reading the table:

- **Zipf 1.1 to 2.0:** `static` loses 8% to 19% of transfers to false rejections. The load generator sends half of all transfers to a payee on the payer's own shard, and every hot account lives on shard 0, so shard 0's slice is asked for half the hot debits while holding a quarter of the balance (30% with the 1.2 headroom): it runs dry and rejects about 20% of the hot account's payments, which is the 18.55% seen at Zipf 2.0 where the hot accounts carry nearly all traffic. `on` and `static-periodic` have zero false rejections at every skew, because they move money to where it is being drawn.
- **`on` versus `static-periodic`:** both sustain the full 20k/s, but `on` does it with about 100 to 125 rebalances a second where `static-periodic` runs 298 (even-out is 6 operations per hot account per 200ms) and pays for it in tail latency: p99 31 to 36 ms at Zipf 1.2 to 2.0 against 10 to 19 ms for `on` and `off`. At 6k/s uniform `static-periodic` is the one mode whose p50 is 647ms against about 12ms for the others: each even-out epoch carries 60 chained cross-shard operations and the backlog it builds does not clear.
- **Escrow is not a throughput win at these settings.** `off` already sustains 20k/s at every Zipf skew, because the hot accounts were sized to be solvent. The one difference in latency is Zipf 1.1, where `off` and `static-periodic` ran with a standing backlog (p50 574 and 500ms, drain 0.7 and 0.6s) and `static` and `on` did not (p50 13 and 14.5ms). With one run per cell I cannot separate that from run-to-run variance at the knee, so I would not claim escrow caused it.
- **Uniform at 20k/s is above this design's capacity in every mode**, escrow off included: p50 12 to 15s, 540 to 560 in-window ok/s, 554k to 584k outcomes the client gave up on (`outcome_unknown`). It is not a regression: a 10s uniform run at the milestone 2 commit (`be08f51`, no retries, one-off and not recorded in `bench/results`) also had p50 11.2s and drained in 25s. The milestone 2 ceiling of 35k/s was measured with Zipf 1.2, which concentrates every payer on shard 0; with a uniform payer every shard is both payer and payee and the credit-only waits force far more flushes. Uniform drains at 6k/s and collapses at 10k/s, so the 6k/s rows below compare the modes under capacity.
- **Retries amplify overload.** In the saturated uniform runs the client sent 0.97 to 1.15 million retries for 570k to 600k scheduled payments. A retry does not cancel the attempt it replaces: the abandoned attempt is already in the sequencer's inbox and gets sequenced anyway, so each timeout adds load instead of shedding it. The sequencer needs admission control or cancellation of abandoned requests before retries are safe to leave on near saturation.
- **CPU** (whole-run `ps` totals): the sequencer used 22 to 25 CPU-seconds per 30s Zipf run and the busiest shard (always shard 0, which holds the hot accounts) 3 to 7. Uniform runs at 20k/s took 28 to 41 sequencer CPU-seconds. The sequencer, not a shard, is the busiest process.

Uniform payer at 6k/s (under capacity):

| payer | escrow | ok/s | p50 ms | p99 ms | p99.9 ms | false rejections | rebalances/s | drain s | checker |
|---|---|---|---|---|---|---|---|---|---|
| uniform 6k/s | off | 6,003 | 12.4 | 48.2 | 65.2 | 0.00% | 0 | 0.0 | PASS |
| uniform 6k/s | static | 6,003 | 11.9 | 22.5 | 26.7 | 0.00% | 0 | 0.0 | PASS |
| uniform 6k/s | static-periodic | 6,003 | 647 | 1,052 | 1,227 | 0.00% | 254 | 1.1 | PASS |
| uniform 6k/s | on | 6,003 | 12.8 | 82.2 | 88.4 | 0.00% | 0 | 0.0 | PASS |

**Retry run** (`escrow-idempotency on zipf1.2 drop5`: escrow on, Zipf 1.2, `--drop-reply-pct 5`): 599,898 payments scheduled and 599,898 ok, **31,807 retries**, 30,170 of those answered as duplicates the client saw (the other 1,637 retries had their own replies dropped and were retried again), **0 unknown outcomes**, 0 rejections. The epoch log holds 631,705 transfer occurrences: 599,898 applied and 31,807 duplicates. **I5 PASS** (30,170 keys seen again, none applied twice inside the 4000-epoch window) and **I3 PASS** (4000 balances, 30 slices and 347,997 idempotency keys match the replay). Throughput matched the run without drops (19,997 ok/s); the cost is in the tail: p99 2.08s and p99.9 4.17s, one and two 2s attempt timeouts.

Every result JSON from these runs records `dirty: true` except the first: `bench/results` files from earlier runs in the same sweep were untracked while later runs started. All were built from commit `1bda2d0`.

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
