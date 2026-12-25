# A1 / A4 durability diagnostics

Hashed Zipf 1.2, 50% cross-shard, 500us inject delay, escrow off unless noted, fsync on, 15s, seed 1, K=10. Pre-fix runs are labeled `pre-fix` and were taken on `dc45663` with a dirty tree, before group commit. Post-fix runs are labeled `post-fix A1` and were taken after the group-commit and presumed-abort changes, also on a dirty tree.

Durable latency is the time from append start until the record is durable. Fsync rate uses the span from the first append to the last. On this host Go 1.27.3, `os.File.Sync` calls `internal/poll.FD.Fsync`, which issues `fcntl(F_FULLFSYNC)` and falls back to `fsync` only when that call returns `ENOTSUP`. The earlier note that `File.Sync` was plain `fsync` was wrong.

## Required points

| run | status | window ok/s | success | drain s | p99 ms |
|---|---|---:|---:|---:|---:|
| pre-fix 2PC no-wait 3k | drained | 1546 | n/a | 5.24 | 18366 |
| post-fix 2PC no-wait 3k | drained | 1689 | 0.562 | 29.63 | 29311 |
| pre-fix sequencer 8k | drained | 7991 | n/a | 0.013 | 19.6 |
| post-fix sequencer 8k | drained | 7991 | 1.000 | 0.012 | 18.8 |

Success rate is `(ok + insufficient_funds) / scheduled`. Pre-fix JSON did not record it. The pre-fix no-wait 3k run completed 23194 ok and 21866 lock conflicts out of 45060 scheduled.

## Per-log durability, pre-fix

Every 2PC log and the epoch log fsynced once per record.

2PC parallel no-wait, escrow off, 3k (`20261225T213949Z`):

| log | records | fsyncs | fsync/s | rec/fsync | durable p50 ms | durable p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| shard-0 | 2044 | 2044 | 105.3 | 1.00 | 9.00 | 15.7 |
| shard-1 | 2149 | 2149 | 107.4 | 1.00 | 8.99 | 16.0 |
| shard-2 | 2140 | 2140 | 108.1 | 1.00 | 8.98 | 16.0 |
| shard-3 | 2169 | 2169 | 107.3 | 1.00 | 8.99 | 15.9 |
| coordinator-0 | 362 | 362 | 18.0 | 1.00 | 8.98 | 18.0 |
| coordinator-1 | 378 | 378 | 18.9 | 1.00 | 9.12 | 18.2 |

Sequencer escrow off, 8k (`20261225T214016Z`):

| log | records | fsyncs | fsync/s | rec/fsync | durable p50 ms | durable p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| epoch log | 2998 | 2998 | 199.8 | 1.00 | 3.68 | 3.86 |

## Per-log durability, post-fix

2PC parallel no-wait, escrow off, 3k (`20261225T214835Z`):

| log | records | fsyncs | fsync/s | rec/fsync | durable p50 ms | durable p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| shard-0 | 13528 | 5549 | 124.4 | 2.44 | 18.5 | 42.5 |
| shard-1 | 11486 | 1792 | 76.7 | 6.41 | 24.4 | 46.7 |
| shard-2 | 12802 | 3534 | 95.6 | 3.62 | 21.8 | 44.6 |
| shard-3 | 10311 | 1455 | 76.9 | 7.09 | 22.7 | 43.4 |
| coordinator-0 | 1402 | 933 | 56.8 | 1.50 | 14.8 | 30.5 |
| coordinator-1 | 1472 | 967 | 58.8 | 1.52 | 14.8 | 30.3 |

Shard record counts rose because single-shard transfers now write a durable COMMITTED record, and cross-shard commits write an unforced COMMITTED record. The sequencer still fsyncs once per epoch: the epoch loop waits for that epoch to be durable before it closes the next one, so the group size stays 1.

Sequencer escrow off, 8k (`20261225T214927Z`):

| log | records | fsyncs | fsync/s | rec/fsync | durable p50 ms | durable p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| epoch log | 2999 | 2999 | 200.0 | 1.00 | 3.28 | 3.47 |

## Block profiles

Pre-fix shard 0 at 2PC no-wait 3k spent its block time in `Server.submitOp`: Prepare 12.0h, Transfer 16.7h, Abort 9.2h of cumulative delay. Handlers were waiting on the single 2PC executor. That executor fsynced every prepare, about 9 ms, which caps one shard near 110 prepares per second.

Pre-fix coordinator 0 spent 81.9% of block delay in `runtime.selectgo` and 18.1% in `WaitGroup.Wait`, inside Prepare, Abort, and same-shard Transfer RPCs. Commit itself was under 1%.

Pre-fix sequencer shard 0 at 8k blocked mostly while idle in `selectgo` (92.8%). `decisionBox.wait` was 11.3s cumulative, not the limiter at this rate.

## Why every 2PC variant saturated at 6k

The escrow-base sweep on this branch already showed sequential wait-sorted, parallel no-wait, and parallel wait-die all failing to drain at 6k (`20261225T211239Z`, `20261225T211400Z`, `20261225T211519Z`). The pre-fix 3k measurement shows the cause. Each shard executor appended one prepare and called `fsync` before the next operation, at about 9 ms and about 107 fsyncs per second. A 6k offered load with 50% cross-shard needs far more durable prepares than that, and the same executor also runs commits and aborts. Coordinators added another ~9 ms fsync per commit decision, serialized by `logMu`. Same-shard transfers did not fsync, so they carried most of the successful completions while cross-shard commits stayed near 37 per second across both coordinators (740 decision records in about 20 s).

## Why 2PC escrow-on was slower than escrow-off at 6k

At 6k, no-wait escrow-off completed 2927 ok/s and no-wait escrow-on completed 1579 ok/s (`20261225T211400Z`, `20261225T212007Z`). Escrow lets hot-account debits prepare without the exclusive lock, so more prepares are admitted and each admitted prepare fsynced on the single executor. The pre-fix 3k escrow-on run shows the same shape: shard 0 wrote 6112 prepare records against 2044 with escrow off, the run did not drain, and coordinator 0 logged 1762 commit deadline retries. Escrow-off rejected many conflicting prepares as `lock_conflict` before any log write, so those rejections did not consume an fsync. Escrow-on turned those conflicts into durable prepares, and commits then queued behind the executor until the 10 s commit attempt timed out.

## Why wait-die was slower than sequential

At 6k, wait-die completed 573 ok/s and sequential wait-sorted completed 1077 ok/s. At the pre-fix 3k point, sequential completed 1078 ok/s and wait-die 697 ok/s, and both failed to drain. Wait-die recorded 22606 cross-shard attempts and 97441 restarts, 4.31 restarts per attempt. Each restart repeats both prepares and both aborts. Shard logs wrote about 6900 records each, against about 4300 to 5300 for sequential, while coordinator decision logs wrote only 1710 commits against 8585 for sequential. The extra durable prepares did not become commits.

Post-fix wait-die at 3k completed 1992 ok/s but still did not drain. The backoff is now a random 0.5 to 2 ms, and restarts rose to 735516 + 998920 across 22606 attempts, about 76.7 restarts per attempt. Group commit absorbed the prepare storm at 22 to 41 records per fsync, but the run still hit the drain bound.

## Post-fix comparison runs

| run | status | window ok/s | success | drain s | p99 ms |
|---|---|---:|---:|---:|---:|
| pre-fix sequential 3k | saturated | 1078 | n/a | 60 | 60031 |
| post-fix sequential 3k | saturated | 1061 | 0.353 | 60 | 60031 |
| pre-fix wait-die 3k | saturated | 697 | n/a | 60 | 60031 |
| post-fix wait-die 3k | saturated | 1992 | 0.663 | 60 | 60031 |
| pre-fix no-wait escrow-on 3k | saturated | 1284 | n/a | 60 | 60031 |
| post-fix no-wait escrow-on 3k | saturated | 1886 | 0.628 | 60 | 24478 |

Group commit raised records per fsync above 1 on every 2PC log. It did not make 3k a sustained 2PC rate: no-wait success stayed 56%, and making single-shard transfers durable added fsyncs that the pre-fix path skipped. Durable p50 on the shard logs rose from about 9 ms to about 18–24 ms because a record now waits for its batch fsync.
