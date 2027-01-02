# Bug log

Append-only. Add an entry before fixing a failed test, invariant check, run, or anything that behaved unexpectedly. Fill symptom and how it was found immediately. Fill root cause and the fix commit once resolved. Do not delete or rewrite old entries; mark them resolved. Also log design surprises, not only crashes.

## Template

## BUG-NNN: <short title>
- Date / milestone:
- Symptom:
- How it was found:
- Root cause:
- Fix: (commit hash)
- Invariant protected: I1-I6 or none
- What I learned:
- Status: open / resolved

## BUG-001: self-transfer mints money
- Date / milestone: 2026-12-21 / day 1
- Symptom: A transfer whose payer and payee are the same account increases that balance by the transfer amount, so the shard total grows. In the failing case the total went from 40000 to 40280 cents on a 280-cent self-transfer of acct-000047.
- How it was found: `go test -race ./internal/exec`, TestApplyRandomTransfersConserveMoney, operation 45.
- Root cause: The credit was stored from the pre-debit balance. When payer and payee are the same account, that write replaces the balance with original+amount.
- Fix: 4515bd5372d12a67885ef74f2fe3f647c53f9dd0
- Invariant protected: I2
- What I learned:
- Status: resolved

## BUG-002: investigate script prevented shards from starting
- Date / milestone: 2026-12-21 / day 1
- Symptom: Saturation run reported ~2.7M `rpc_error` rejections and zero successful transfers. No shard was listening.
- How it was found: `bench/investigate_180k.sh` first run; loadgen output in `bench/results/saturation-20261222T004039Z/`.
- Root cause: With `set -u`, expanding an empty bash array (`pprof_flag[@]`) on shards 1–3 aborted the start loop before any process listened.
- Fix: 06a1cac74f69887a63bb11041034f6dfced230fc
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-003: back-to-back bench runs without fresh shards
- Date / milestone: 2026-12-21 / day 1
- Symptom: Dual loadgen immediately after a single-generator hammer showed millions of `rpc_error` and misleadingly low throughput while shards still held drained hot-account state and queued load.
- How it was found: Comparing single vs dual in `investigate_180k.sh` without restarting shards; `bench/results/saturation-20261222T004120Z/load-dual.log`.
- Root cause: Bench scripts only trapped their own PIDs and did not kill prior shards/loadgens or wait for health before load.
- Fix: 06a1cac74f69887a63bb11041034f6dfced230fc
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-004: p50 latency falls as offered load increases
- Date / milestone: 2026-12-21 / day 1
- Symptom: Zipf sweep p50 drops from ~412µs at 500/s scheduled to ~69µs at 20k/s (same 30s runs, seed 1). Higher load is faster at the median.
- How it was found: Rate sweep rows in `bench/results/index.csv` (`day1 sweep 500` … `day1 sweep 20k`).
- Root cause:
- Fix:
- Invariant protected: none
- What I learned:
- Status: open

## BUG-005: ledger Apply is not the CPU bottleneck at extreme rate
- Date / milestone: 2026-12-21 / day 1
- Symptom: At ~180k/s scheduled (15s window), shard-0 pprof shows gRPC decode/transport dominates; `submit`/`Apply` ~1% cumulative. Single `loadgen` ~610% CPU; Zipf puts ~400% on shard 0 vs ~13–52% on other shards.
- How it was found: `bench/investigate_180k.sh`, `bench/results/saturation-20261222T004120Z/shard0-cpu.pprof`, `bench/SATURATION.md`.
- Root cause:
- Fix:
- Invariant protected: none
- What I learned:
- Status: open

## BUG-008: coordinator leaves locks when Commit RPC fails
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: After a saturated 2PC run (`cross-shard-sequencer 2pc 100pct d0`), I2 reported total 39999999963 cents, 37 cents short, while rpc_error rejections were still high. Prepared funds stayed reserved when the client deadline canceled Commit.
- How it was found: Failed checker retries on `bench/results/20261224T161524Z.json` during the cross-shard sweep.
- Root cause: crossShard returned on Commit RPC error without calling Abort, so prepared funds stayed reserved when gRPC canceled the coordinator context at the loadgen deadline.
- Fix: c180fb2652ccaa947dcaee4021d35ff9e4935cb6
- Invariant protected: I2
- What I learned: A failed RPC means "outcome unknown", not "didn't happen". The Commit I treated as failed could already have applied on the shard, and reacting to the error with Abort was wrong in a way that only showed up later as BUG-010. The fix I wrote here was itself half a bug. Any error handler on a state-changing call has to ask whether the other side might have acted anyway.
- Status: resolved

## BUG-009: 30s loadgen deadline under 2PC saturation
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: 2PC runs at 20k/s and high cross-shard percentage report `rpc_error` and all-response latency p50 at about 30s while the checker still sees money drift if drain ends early.
- How it was found: Cross-shard sweep `bench/results/20261224T161319Z.json` and `bench/results/20261224T161524Z.json`.
- Root cause: Every transfer RPC used a fixed 30s context timeout. Cross-shard 2PC queueing regularly exceeds that under open-loop load.
- Fix: c180fb2652ccaa947dcaee4021d35ff9e4935cb6
- Invariant protected: I2
- What I learned: A client deadline ends the client's wait, not the server's work. The transfer keeps moving through prepare and commit after the client has given up, so a timeout is one more source of messages arriving after their sender stopped caring. Raising the deadline only hid the overload. Measuring it honestly needed a bound on the harness (`--max-drain`, BUG-012), and correctness needed the server to react to cancellation.
- Status: resolved

## BUG-006: loadgen histogram is updated without synchronization
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: The race detector reports concurrent reads and writes inside hdrhistogram while open-loop request goroutines record latency. Percentiles from a run can be wrong or the process can panic.
- How it was found: `go test -race -count=1 ./internal/loadgen/`, TestOpenLoopSchedulesManyRequests. The race is on `hist.RecordValue` in `internal/loadgen/loadgen.go`.
- Root cause: Request goroutines called RecordValue on one histogram with no lock. hdrhistogram mutates internal counts and is not concurrency-safe.
- Fix: 1d7910f983973231e81154c056d2a65e89115c6b
- Invariant protected: none
- What I learned: The measurement tool is code too, and it can be wrong in the same ways as the system it measures. Percentiles from day 1 were computed by a racy histogram and looked plausible. Run the race detector on the harness, not just the ledger, and check whether a library type is safe for concurrent use before sharing it across goroutines.
- Status: resolved

## BUG-007: per-payment cross-shard decisions cause head-of-line blocking
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: In sequencer mode each cross-shard payment sends one ExchangeChecks RPC. The payee shard waits once per such payment, so one network wait sits on the head of the epoch. A first sweep at 20k/s with inject-delay 500us showed sequencer throughput collapsing and client timeouts once cross-shard traffic rose (see `bench/results/20261224T155748Z.json` and `bench/results/20261224T160002Z.json`). Naive end-of-epoch batching would deadlock: two shards can each wait for a decision the other is still holding.
- How it was found: Design review of sequencer-mode execution, then the interrupted 20k/s cross-shard sweep (`cross-shard-sequencer seq 25pct d500` and `seq 50pct d500`).
- Root cause: Decisions were sent per payment, and the payee executor blocked on each one. Buffering until epoch end without flushing before a wait lets two shards stall on each other.
- Fix: 318d3bb3f5f4bf29b0ea4aeacf3dacf38b4d867a
- Invariant protected: none
- What I learned: Batching changes a system's liveness, not just its cost. Per-message sends paid one network wait per payment. Plain end-of-epoch batching would have traded that for a deadlock, with two shards each holding the decision the other needs. The rule that makes it safe is simple and general: anything that buffers outgoing messages must flush them before it blocks waiting on incoming ones.
- Status: resolved

## BUG-010: abort after a successful 2PC commit drops money
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: A saturated 2PC run left I2 short by 37 cents (`bench/results/20261224T161524Z.json`). Prepare only locks and checks funds; it does not change balances. A short total means a debit committed without the matching credit.
- How it was found: Checker I2 FAIL on `cross-shard-sequencer 2pc 100pct d0` after the load generator hit its RPC deadline.
- Root cause: Commit on the payer can succeed and then the payee Commit can fail or be canceled. Abort after that point cannot undo a finished debit, because Abort only releases a still-prepared lock. The earlier BUG-008 change aborted on Commit RPC error, which cannot restore a debit that already committed.
- Fix: 7121034a2c643b1b09bfc88c5fd564613638b549
- Invariant protected: I2
- What I learned: 2PC has a commit point, and it is the moment both prepares say yes, not the moment the Commit RPCs land. Before that point the only safe direction is backward (abort). After it, the only safe direction is forward: retry Commit until both sides have applied it, no matter what errors or cancellations arrive. My code let a late error, a canceled context arriving after the decision, push a decided transaction backward. Abort cannot undo a finished debit, so the money vanished. Two consequences matter for later milestones. First, the decision is currently held only in coordinator memory, so a coordinator crash between the two commits still loses money; making the decision durable and recoverable is the real fix. Second, only the I2 total check caught this, as 37 cents out of 40 billion. Unit tests of each step passed, because each step was correct on its own; the bug was in the order of messages.
- Status: resolved

## BUG-011: retried 2PC Commit returns not_prepared after the first Commit applied
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: After the BUG-010 coordinator change, `cross-shard-sequencer 2pc 100pct d0` still failed I2: total 39999994909 cents, delta -5091 (`bench/results/20261224T163848Z.json`). Checker retries did not recover.
- How it was found: Sweep retry of 2PC 100% cross-shard at 20k/s; checker output in `bench/results/20261224T163848Z.checker.json`.
- Root cause: If Commit applies on the shard but the RPC reply is lost or the coordinator retries, the second Commit finds no prepared record and returns not_prepared. The coordinator then stops without crediting the payee, so the debit is permanent.
- Fix: 1e3cb143712fec684e517f55469bc30d4c0f83c1
- Invariant protected: I2
- What I learned: Once BUG-010 made the coordinator retry Commit, Commit had to be idempotent, and it wasn't. Each fix for one kind of late message created the next one. The shard's state only described in-progress work (the prepared record). After a Commit applied, the record was gone, and "no record" meant three things: never prepared, already committed, or already aborted. The retry hit that ambiguity and got the wrong answer. Any message that can be retried needs the receiver to remember finished outcomes, not just pending ones. The same pattern came back in BUG-012 as an abort tombstone for an Abort that arrives before its Prepare. Both maps grow without limit today. Deciding when a remembered outcome can be forgotten, which depends on knowing no more retries can arrive, is a question replication and recovery will have to answer.
- Status: resolved

## BUG-012: 2PC at 20k/s with 500us delay builds an unbounded backlog behind hot-account locks
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: `cross-shard-sequencer 2pc 50pct d500` completed only 348658 of 570396 transfers (11622 ok/s against 20000/s offered), with 221738 `rpc_error`, all-response p50 18.9s and p99 at the 60s histogram ceiling, and drain_seconds 120 (`bench/results/20261224T202720Z.json`). The 75% and 100% points never finished: drain grew past 40 minutes and the runs had to be killed. Sequencer mode at the same settings drained in under 8s.
- How it was found: Completing the 20k/s cross-shard sweep; the bench driver waited on in-flight requests with no upper bound.
- Root cause: Under Zipf 1.2 the hottest accounts are locked for at least two delayed round trips (prepare, then commit, each paying the 500us injected delay) per cross-shard transfer, so each hot account serializes at a few hundred transfers per second while the open-loop generator keeps offering 20k/s. Commands queue in the per-account lock queues without bound. Two things made it worse. First, when a client deadline expired, its Prepare stayed parked in the shard's lock queue and later acquired the lock for a transfer nobody would commit. Second, the coordinator's Abort for an account it never locked waited in that same queue behind the hot lock. The harness also had no drain bound, so one saturated point could stall the sweep indefinitely.
- Fix: `5b1099b798f9d6370d5ad60a822625abc8db2c65` (coordinator aborts and releases locks once the client context is canceled; shards refuse a Prepare whose context is already canceled, answer Abort/Commit for unprepared transactions without queueing behind the lock, and tombstone an Abort that arrives before its Prepare) and `0d6b867decbb109c3a2c82edca70584856896d99` (loadgen `--max-drain`, default 60s, records the run as `saturated: did not drain` with the in-flight count; the bench driver then stops the sequencer/coordinators and runs the checker against the still-running shards). The overload itself is a capacity limit of 2PC on hot accounts, not removed by this fix; the run now ends in bounded time and reports it.
- Invariant protected: none (liveness and benchmark validity)
- What I learned: A lock held across a network round trip caps an account at about 1/(lock hold time), however many cores there are. Zipf skew puts the whole load on exactly those accounts, so 2PC's throughput is set by the hottest account and the network delay, not by the hardware. The sequencer never holds a lock across the network, which is why it degraded gracefully at the same settings. Under overload, work nobody is waiting for must be dropped as early as possible: canceled prepares should never take a lock, and an abort should not queue behind the lock it is trying to release. A benchmark harness also needs its own bound, or one saturated point turns a sweep into a 40-minute hang.
- Status: resolved

## BUG-013: 2PC coordinator gives up on a decided commit after 30s, losing money at the drain cutoff
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: Rerunning `cross-shard-sequencer 2pc 50pct d0` with `--max-drain` failed I2 with a stable delta of -160 cents (`bench/results/20261224T213626Z.json`). A repeat with coordinator logging failed with -1853 cents (`bench/results/20261224T214320Z.json`); the coordinators logged 44 `payer commit gave up` and 2 `payee commit gave up after payer commit`, all `DeadlineExceeded`. A 15s run with a 10s drain bound passed (`bench/results/20261224T214201Z.json`).
- How it was found: Rerunning the 2PC sweep points that predated `--max-drain`, as requested, so the whole table uses one harness.
- Root cause: Two problems combine. First, the coordinator does not keep its own rule from BUG-010: once both prepares succeed it must finish both commits, but `commitWithRetry` stops after 5 attempts or a 30s deadline. If the payer Commit applied on the shard but its reply missed the deadline, or the payee Commit never got through, the coordinator returns an error, the payee is never credited, and the payee lock stays held forever. Second, shard commits on hot accounts take that long because lock release is linear in the queue length: `Locks.Release` hands back every waiter parked on the account, and the executor re-runs each one, so one takes the lock and the rest park again. With around 100k transfers queued behind a hot account, every Commit costs a full pass over that queue on the single executor goroutine, and commits wait behind that work in the shard's op channel. The drain cutoff makes it worse: the load generator cancels about 270k requests at once, and the resulting Abort storm competes with the commits still in progress.
- Fix: `0e64a0b250f6a8cd59910f1d0e588c2799685e42`. Once both prepares succeed, the coordinator retries each Commit until the shard answers, with a 10s timeout per attempt, backoff from 10ms up to 1s, and no overall deadline. The shard's lock release now wakes waiters one at a time in arrival order and stops at the first one that takes the lock, so a release no longer re-runs the whole queue. The bench driver's grace before force-killing a coordinator went from 30s to 120s, because killing one mid-commit is a coordinator crash, which is still unrecoverable. Verified on the failing configuration (`bench/results/20261224T214837Z.json`): I2 passes, one commit needed a retry and then succeeded, and successful transfers rose from 6240/s to 12594/s.
- Invariant protected: I2
- What I learned:
- Status: resolved

## BUG-014: sequencer shutdown logs an epoch the shards never receive
- Date / milestone: 2026-12-25 / escrow-idempotency
- Symptom: A 5s smoke run of escrow "on" with `--drop-reply-pct 5` failed I3 although I1, I2 and I5 passed: hot-account slices on the live shards were about twice, or half, what a replay of the log gave (for example home slice 334 live against 167 replayed, shard 1 slice 283 live against 450 replayed, the pair summing to the same 617). The same configuration without dropped replies passed, and so did escrow "static" with dropped replies. The failure repeated on every retry of the checker, so it was not shards still catching up.
- How it was found: The first end-to-end run of `bench/run.sh` with escrow on, before any E2 numbers were taken. `TestCloseNeverLeavesALoggedEpochUnsent` reproduces it on its first iteration.
- Root cause: `Sequencer.Close` closed the shard connections and the epoch log without waiting for the epoch loop. Rebalancing keeps the sequencer closing epochs even when no client is sending, so at shutdown the loop could be between `log.Append` and `stream.Send`. That epoch was in the log, so the checker's replay applied it, but the shards never received it, so the live state lacked one rebalance. Money was still conserved because every shard missed the same epoch.
- Fix: `01dc5b0d13bcc647ad9d9ec0a371d9c6e06f5055`. `Close` now stops the loop and waits for it to leave, so the epoch in progress finishes being logged and sent. It then waits, up to 10s, until every shard has acknowledged every epoch that was logged, and only then closes the streams and the log.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-015: idle rebalancing never settles
- Date / milestone: 2026-12-25 / escrow-idempotency
- Symptom: With escrow "on", a smoke run logged 20460 REBALANCE operations for 15008 transfers in 5s, about 4000 a second, and an idle cluster kept closing an epoch every 5ms for as long as it ran (`TestIdleClusterStopsRebalancing`: 120 epochs in 500ms with no client). The epoch log grew without bound.
- How it was found: The same first end-to-end `bench/run.sh` escrow-on run that found BUG-014; the rebalance count in the checker's escrow block was out of proportion to the load.
- Root cause: A shard asked for a top-up whenever its slice was below the threshold and no request was outstanding. A slice can be low simply because the whole account is nearly empty. Each answered request moved half a donor's slice to the recipient, which left the donor below the threshold, so the donor asked next. Requests ping-ponged between slices forever, each one costing an epoch, a decision between two shards and a log record, and none of it served any payment.
- Fix: a shard now asks only if its slice was drawn on (a debit was attempted, successful or rejected) since its last request, and at least `RebalanceCooldown` epochs (default 10) after its last request for that account. A slice nothing is drawing on stays quiet, and a slice that is drawn on and starved still asks. Fixed in `ef75caa8cff0cba1d57aed6454850264b0161936`.
- Invariant protected: none (liveness and log growth)
- What I learned:
- Status: resolved

## BUG-016: single outbound worker serializes cross-shard decision RPCs across peers
- Date / milestone: 2026-12-25 / escrow-idempotency
- Symptom: With retries off and `--inject-delay 500us` at 50% cross-shard, uniform payers saturate just above 6,000/s (`8k/s` drains in 3.94s with p50 1.88s; `bench/results/20261225T152054Z.json`), `static-periodic` at 6k uniform builds a standing backlog of p50 647ms (`bench/results/20261225T050204Z.json`), and `Zipf 1.1` with escrow `off` and `static-periodic` at 20k/s builds a standing backlog of p50 500–575ms across seeds (`bench/results/20261225T045120Z.json`, `20261225T045228Z.json`).
- How it was found: Uniform capacity-knee sweep and outbound-queue instrumentation of `StartSequencerWith` (`internal/shard/sequencer_server.go`) while investigating the uniform 20k collapse; `TestOutboundPeersDoNotHeadOfLineBlockEachOther` reproduces peer head-of-line blocking directly.
- Root cause: `StartSequencerWith` created one shared `outbound` channel and one worker goroutine for all `numShards - 1` peers, calling `client.ExchangeChecks` synchronously. Whenever `Engine.flushDecisions` flushed batches to multiple peers (all 3 peers on a uniform epoch, Shard 0's 3 spread RPCs per hot account in `evenOutOps`, or Shard 0's ~7 flushes/epoch under Zipf), independent peer links queued behind each other's 500us injected network delays (`420us` mean queue wait per RPC at uniform 8k; `1,046us` on Shard 0 at Zipf 1.2 20k).
- Fix: `9c493d5dcac65eb091823156f4751c0e510a21ea`. `internal/shard/sequencer_server.go` (`StartSequencerWith`) gives each peer shard its own buffered `outbound` channel and sender goroutine, preserving per-destination FIFO order while letting `ExchangeChecks` RPCs to distinct peers run concurrently. Uniform 8k d500 drops from p50 1.88s (3.94s drain) to p50 11.5ms (0.01s drain), raising the uniform ceiling by ~50% to ~9.1k/s, and eliminates both the 6k `static-periodic` backlog (647ms to ~10ms) and the 20k `Zipf 1.1` `off`/`static-periodic` standing backlogs (~500–575ms to ~9ms). Above ~9.1k/s, uniform remains bounded by genuine multi-directional `decisionBox.wait` chains across in-order epoch execution.
- Invariant protected: none (throughput and latency)
- What I learned:
- Status: resolved

## BUG-017: sequencer logs and executes already-canceled inbox attempts under retry overload
- Date / milestone: 2026-12-25 / escrow-idempotency
- Symptom: In the initial E2 uniform 20k/s runs (`bench/results/20261225T044631Z.json` .. `20261225T045009Z.json`), goodput collapsed to 540–561 ok/s with p50 12.8–14.8s, 0.97M–1.15M retries, 189,196 logged duplicate executions (`off`), and ~583k `outcome_unknown` client results, even though with retries disabled (`RETRY_WINDOW=0s`) the exact same binary processed ~5,640–5,755 ok/wall-s (`bench/results/20261225T152825Z.json`).
- How it was found: Comparing `escrow-idempotency off uniform` (`RETRY_WINDOW=10s`, `ATTEMPT_TIMEOUT=2s`) against the retries-off uniform sweep (`RETRY_WINDOW=0s`) and inspecting `Sequencer.await` / `Sequencer.loop` (`internal/sequencer/sequencer.go`) and `bench/e2.sh`.
- Root cause: Two things combined. First, `bench/e2.sh` inherited `RETRY_WINDOW=10s` (`ATTEMPT_TIMEOUT=2s`) from `bench/run.sh`, so once offered load (20k/s) exceeded uniform shard capacity, queueing delay crossed 2.0s after ~1.2s (`16,821` ok) and every subsequent attempt timed out and retried until hitting the 10s retry window (`583,414` `outcome_unknown`). Second, `Sequencer.await` queued `pending{op, reply}` into the 262,144-slot `s.inbox` without `ctx`; after `actx` timed out at 2s, `Sequencer.loop` still sequenced, synced to `epochs.log`, and executed those abandoned attempts across all 4 shards alongside their retries (the sequencer-mode counterpart of `BUG-012`).
- Fix: `df944d91519e4b2a4bbcb831fc302c361faca529`. `internal/sequencer/sequencer.go` (`pending`, `await`, `loop`) and `bench/e2.sh`. Client `pending` entries now carry `ctx`, and `loop` drops unsequenced client entries whose `ctx.Err() != nil` before `closeEpoch` assigns an epoch or writes to the log; once sequenced, an operation still executes identically on every shard (`TestCanceledBeforeEpochCloseIsNotLoggedOrApplied`). `bench/e2.sh` also defaults `RETRY_WINDOW=0s` so skew/escrow sweeps measure capacity without retry amplification unless retries are explicitly enabled.
- Invariant protected: none (overload goodput and benchmark validity; preserves I3 and I5 once sequenced)
- What I learned:
- Status: resolved

## BUG-018: hashed 45k and 50k runs lasted about 35 minutes despite --max-drain 60s
- Date / milestone: 2026-12-25 / escrow-idempotency
- Symptom: `escrow-ceiling-hashed seq off zipf1.2 d500 45k s1` (`bench/results/20261225T175825Z.json`) started at 17:58:25Z and wrote its result at 18:33:45Z, about 35 minutes later, while loadgen still recorded `drain_seconds` 60.00. The following 50k off run (`bench/results/20261225T183345Z.epochs.log`) was still inside loadgen after 16 minutes and was aborted with no result JSON. `--max-drain 60s` should have ended each loadgen within about 90s.
- How it was found: The hashed Zipf 1.2 ceiling sweep stopped making progress. Epoch-log mtimes, `pmset -g log`, and an awake rerun of the same 45k point (`bench/results/20261225T192441Z.json`, wall 185s) separated host sleep from shard catch-up.
- Root cause: The Mac entered clamshell sleep at 12:59:26 local, 61s after the 45k run started, and stayed asleep until 13:33:29. Loadgen, the sequencer, and the shards were frozen, so the drain timer did not advance in real time. The 50k run started at 13:33:45 and the machine slept again at 13:34:42. An awake rerun of 45k drained at the 60s bound and finished in 185s, including checker replay of the logged backlog. Shard catch-up after drain adds tens of seconds, not tens of minutes. The harness still had no wall-clock cap, so a frozen or wedged run could occupy the machine until something killed it.
- Fix: `ba9fccf7c0b7dcf107d8d930c6fe5a535e104a06`. `bench/run.sh` stops loadgen and the checker at `duration + max-drain + 120s` and records the run as `aborted: exceeded time cap` with whatever result JSON exists.
- Invariant protected: none (benchmark validity)
- What I learned:
- Status: resolved

## BUG-019: wait-die leaves a younger prepare queued behind a newer lock holder
- Date / milestone: 2026-12-25 / twopc-fairness
- Symptom: `TestConflictingPairsDoNotDeadlock/parallel/wait-die` did not finish. A smaller run of eight conflicting transfers completed one transfer and then hung until the context deadline.
- How it was found: The conflicting-pair test required for parallel wait-die. Shard traces showed two transactions each holding one account while the other transaction's prepare stayed parked.
- Root cause: Wait-die decided whether to wait or die when a prepare first found the lock held. The lock could later pass to a different transaction while that prepare stayed in the queue. An older transaction could then hold one account and wait for the other, while the younger transaction held the other account and remained queued behind the older one. Neither side rechecked the wait-die rule, so the pair waited forever.
- Fix: `36500cd`. After a prepare takes a lock, `twopcState.recheckWaiters` reruns every prepare parked on that account. A younger wait-die waiter is refused and the coordinator retries with the same timestamp. This entry was BUG-014 on the main-based fairness branch; escrow-idempotency already uses BUG-014.
- Invariant protected: none (liveness)
- What I learned:
- Status: resolved

## BUG-020: 2PC commit waits for the log write on the shard executor
- Date / milestone: 2026-12-25 / per-account-waiting
- Symptom: A Commit that was waiting for its COMMITTED record to be written stopped the shard executor. Other accounts could not prepare, commit, or abort until that write returned.
- How it was found: Phase C was paused to check whether `internal/shard/twopc.go` `run2PC` blocks while a PREPARED or COMMITTED record is pending. Prepare and the single-shard transfer already reply from `twopcState.finishDurable`. `twopcState.commit` called `durablelog.Writer.AppendNoSync` on the executor and replied only after that call returned.
- Root cause: Group commit writes on its own goroutine, but `AppendNoSync` waits until the batch is in the file. If the writer is inside an fsync, or the file write itself stalls, the executor stays in `commit` and does not read `ops` or durability completions. The yes/no reply for every other transaction on that shard waits behind that one write.
- Fix: `twopcState.commit` applies the balance change, keeps the lock, and starts the unforced COMMITTED write with `beginDurable`. `finishDurable` releases the lock and replies. A Commit retry that arrives while that write is pending waits for the same callback.
- Invariant protected: none (shard liveness during a log write)
- What I learned:
- Status: resolved

## BUG-021: loadgen rejected three replica addresses per shard
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: The first replicated Calvin smoke (`bench/results/e4-20261226T170914Z/`) started 12 shard processes and then loadgen exited with `num-shards must match address count`. No result JSON was written.
- How it was found: `PHASE=smoke ./bench/e4.sh` after Phase 4 harness work. `cmd/loadgen` already allowed `len(addrs) % numShards == 0`, but `loadgen.validate` still required `NumShards == len(ShardAddrs)`.
- Root cause: Phase 2 listed every replica in `--addrs` (shard-major). Sequencer-mode loadgen does not send transfers to those addresses, but `validate` still treated the list as one process per shard.
- Fix: e42f8b3. `loadgen.validate` accepts a replica multiple of `--num-shards` outside direct mode. Direct mode still requires one address per shard. `TestValidateAllowsReplicaShardAddresses`.
- Invariant protected: none (benchmark startup)
- What I learned:
- Status: resolved

## BUG-022: shard replicas occupied the Raft sequencer ports
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Replicated Calvin smoke `bench/results/e4-20261226T171002Z/` scheduled 2501 payments and recorded 2501 `rpc_error`s, 0 ok. Sequencer logs for ids 1 and 2: `listen tcp 127.0.0.1:50061: bind: address already in use` and the same for 50062. Only sequencer 3 listened, so the Raft group never elected a leader. The checker then failed I3 because no epoch log was collected.
- How it was found: `PHASE=smoke ./bench/e4.sh` after BUG-021. Shard logs showed replicas listening on 50051–50062.
- Root cause: Four shards with three replicas bind `BASE_PORT` 50051 through 50062. Sequencer replicas still defaulted to 50061–50063, so two of the three Raft processes could not bind. `bench_wait_tcp` succeeded against the shard already on those ports.
- Fix: 0f5157b. Default `SEQUENCER_PORT` is 50081, above the 12 replica shard ports and the coordinator range. Sequencer health also requires the process that was just started to still be alive.
- Invariant protected: none (benchmark startup)
- What I learned:
- Status: resolved

## BUG-023: checker I4 indexed replica dumps as if they were shards
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Replicated Calvin smoke `bench/results/e4-20261226T171144Z/` completed 2501/2501 payments, then `cmd/check` panicked: `index out of range [4] with length 4` in `check.checkI4`. The checker retried until the settle bound and the run failed.
- How it was found: `PHASE=smoke ./bench/e4.sh` after BUG-022. Stack: `EvaluateSequencer` → `checkI4` with a 4-dump replica slice and `Replicas=3`.
- Root cause: `withLogReplicas` checked each replica's four shard dumps through `EvaluateSequencer`, which ran I4 whenever `Params.Replicas > 1`. I4 expects `NumShards * Replicas` dumps in shard-major order.
- Fix: 8a70274. `withLogReplicas` evaluates each replica with `Replicas=1`, then runs `CheckI4` once on the full dump list. `checkI4` fails instead of panicking when the dump count is wrong. `TestI4RejectsShortDumpList`.
- Invariant protected: I4
- What I learned:
- Status: resolved

## BUG-024: failover harness killed the wrong pid, 2PC retries stuck to one coordinator, I5 counted cross-shard commits twice
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Preflight `bench/results/e4-preflight-20261226T171330Z/` killed `127.0.0.1:50082`, but sequencer 2's epoch log still held the full run and no other node logged `became leader`. The 2PC half completed 3137 of 29980 payments, 26843 unknown outcomes, then I5 failed `key "1-2" applied twice` even though each shard log had that key once. The checker retry loop then exhausted local ports (`can't assign requested address`).
- How it was found: 15s failover preflight after the replicated Calvin smoke. `lsof -ti :port` lists clients as well as the listener. Loadgen 2PC dialer captured one coordinator per payment, so retries never left a killed coordinator. `check.Check2PCI5` used one seen-map for every shard.
- Root cause: Three separate faults. The kill helper did not require `LISTEN`. A 2PC payment kept the coordinator chosen on the first attempt. I5 treated a cross-shard commit, which writes the client key on both participants, as a double apply.
- Fix: fcdc712. `bench_pid_on_port` selects the listener. 2PC loadgen rotates coordinator after an RPC error. `Check2PCI5` keys on `(shard, key)`. Recover resends and presumed-aborts in parallel so a restarted coordinator listens sooner. The checker settle loop retries only connection or settle failures.
- Invariant protected: I5
- What I learned:
- Status: resolved

## BUG-025: 2PC failover sent every payment to coordinator 0, and Recover never finished listening
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Preflight `bench/results/e4-preflight2-20261226T171851Z/` Calvin leader kill passed I1–I6 with 29978/29980 ok. The 2PC half completed 1021 of 29980 payments, 28959 unknown outcomes, and 211188 retries. Coordinator 1's decision log held 126 txns against coordinator 0's 1297. Restart of coordinator 0 timed out waiting for `127.0.0.1:50071`. The restarted process later logged `listening` only after Recover, and Recover kept retrying commits while local ports were exhausted (`can't assign requested address`).
- How it was found: 15s 2PC coordinator-kill preflight after BUG-024. `internal/loadgen.dialTargets` kept one global coordinator index starting at 0, so every payment used coordinator 0 until an error, and concurrent errors ping-ponged the index back onto the dead process. `commitUntilDone` ignored context cancellation, so Recover's 30s deadline never returned and `cmd/coordinator` listened only after Recover.
- Root cause: The BUG-024 rotation used a shared index instead of the original per-payment round robin, and it advanced that index on every error, including errors from a coordinator the generator had already left. Recover reused the live commit retry loop, which is intentionally unbounded.
- Fix: eaa0b61. Each 2PC payment round-robins to a coordinator and, on RPC error, that payment alone moves to the next coordinator. `commitUntilDone` stops when Recover's context ends. Recover returns that error, and the coordinator still listens so shards holding PREPARED can inquire. The bench fails the run if the restarted coordinator does not listen.
- Invariant protected: I5
- What I learned:
- Status: resolved

## BUG-026: 2PC prepared-lock inquiry opened a new connection per query and stalled the run
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Preflight `bench/results/e4-preflight3-20261226T172328Z/` completed 3308 of 29980 payments. The timeline shows about 2000 ok/s for the first 2s, then zero completions until the 10s retry window expired. Coordinator kill was at t=5s, so the stall started before failover. Recover then failed to reach shards (`can't assign requested address`), and the checker could not dump shard 0.
- How it was found: 15s 2PC coordinator-kill preflight after BUG-025. Timeline buckets at 0–2s are healthy; buckets from 2s to 10s have `ok=0` and `completed=0`. Coordinator 0's restart log is the first place the port exhaustion appears.
- Root cause: `watchPrepared` runs for every successful prepare. After 200 ms, `askCoordinator` dialed each coordinator with `grpc.NewClient` and closed the connection. Under 2000 payments/s those short-lived connections filled the ephemeral port range, so later RPCs, Recover, and the checker all failed to dial.
- Fix: f569f65. Shards keep one gRPC connection per coordinator and reuse it for QueryTxn. A restarted coordinator loads the decision log, listens, then resends unacked commits, so inquiry can proceed while recovery is still running. `TestPreparedLockAsksCoordinatorOnSharedConnection`.
- Invariant protected: I2
- What I learned:
- Status: resolved

## BUG-027: Raft shutdown stopped applying before the last committed epoch reached the shards
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Replicated Calvin at 8k/s with escrow on and no fault, `bench/results/e4-calvin8k-nofault-20261226T172751Z/`, failed I3: `shard 0 slice acct-000333 dump 665 replay 333; shard 1 slice acct-000333 dump 4735 replay 5067`. A later 8s run left every shard at `digest_epoch` 953 while the collected epoch log held 954 records. Follower 2's epoch log had 954 records; the leader's had 953.
- How it was found: I3 after an otherwise drained 8k/s run. The last logged operation was `REBALANCE` of `acct-000333` from shard 0 to shard 1. Replay applied it; the dumps did not.
- Root cause: `raftseq.Node.Stop` stopped the Raft loop before `Sequencer.Close`. A commit that followers had already applied could still be waiting on the leader. The leader then timed out the propose, never sent that epoch, and the checker collected the longer follower log.
- Fix: acf9732. `Node.Stop` closes the sequencer first, while Raft is still applying, then stops the Raft loop. I3 also fails when a shard `digest_epoch` does not match the end of the log. `TestStopDeliversTheLastCommittedEpoch`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-028: apply lag looked like a missing epoch, and FetchEpochs blocked on a frozen leader
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: After a sequencer leader kill, replicated Calvin at 2k/s drained slowly or not at the offered rate. `bench/results/e4-20261226T173814Z/` completed with checker PASS but only 1629 ok/s and 9.3s drain on zipf seed 1. A later escrow-off kill `bench/results/e4-diag-escrowoff-20261226T174339Z/` drained in 5.5s with p99 5.9s. SIGSTOP of the leader left FetchEpochs hung on that process.
- How it was found: E4 Calvin leader-kill runs after BUG-027. Shard traces fetched whenever `epoch.Number > lastApplied+1`, including when later epochs were already queued and apply was behind. `fetchFrom` used one 3s deadline across every sequencer address, so a SIGSTOP leader that still held TCP consumed the deadline before the new leader was asked. A 40s epoch log also exceeded the default 4 MiB gRPC message size.
- Root cause: Gap detection used apply progress instead of the next queued epoch number. Fetch opened a new connection per attempt and did not bound each sequencer separately. The sequencer process still used the default gRPC message size, so catch-up FetchEpochs of a long log failed.
- Fix: 16d4ea0. `Server.nextQueuedSeq` / `noteQueued` track the stream queue. `EpochStream` fetches only when the stream skipped a number and does not apply past an open gap. `fetchEpochs` reuses connections, gives each sequencer 400 ms, and skips a frozen peer. `cmd/sequencer` raises send/recv limits to 256 MiB. `TestInOrderEpochsDoNotFetchWhenApplyLags`, `TestFetchEpochsSkipsAFrozenSequencer`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-029: a restarted replica missed decisions and stalled DumpState
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Calvin shard-replica kill `bench/results/e4-20261226T182052Z/` completed 788 ok/s at 39% success. The checker then failed I1/I2: `shard 0 (127.0.0.1:50051): rpc error: code = DeadlineExceeded`. Later replica-kill diagnostics through `bench/results/e4-diag-replicakill6-20261226T183116Z/` still timed out dumping shard 0 even when loadgen itself drained.
- How it was found: `PHASE=calvin-faults` replica kill after the fetch fix. Restarted shard 0 logged a second listen, then DumpState never returned. Cross-shard payments on the restarted replica waited forever for ExchangeChecks sent while it was down.
- Root cause: Catch-up fetched peer decisions once, before live peers had applied the last fetched epoch, and never fetched again. The restarted replica applied the committed prefix while no sequencer stream was reading results; the 64-slot result buffer filled and the executor stopped, so DumpState queued behind apply. Catch-up also replayed epochs the stream had already queued. The checker treated DeadlineExceeded as a permanent failure and stopped retrying.
- Fix: 16d4ea0. `catchUp` waits until a live peer's `digest_epoch` covers the fetched prefix, then fetches decisions again after replay. `Engine.waitDecision` calls `FetchMissing` while a decision wait is outstanding. `runEpochs` starts the gate after `lastEpoch` and drops a result rather than blocking when no stream is reading. `bench/run.sh` retries the checker on DeadlineExceeded. `TestReplicasMatchDigestsAndCatchUp`.
- Invariant protected: I3, I4
- What I learned:
- Status: resolved

## BUG-030: a new Raft leader routed escrowed accounts as plain balances
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: E4 Calvin leader-kill with escrow on left extra `slice_insufficient` rejections after failover. `bench/results/e4-20261226T173814Z/` zipf seed 1 recorded 208 false rejections. The new leader had applied the original PROMOTE epochs as a follower, but its in-memory escrow table was empty.
- How it was found: E4 Calvin runs after the sequencer began replicating. `Sequencer.BecomeLeader` called `promoteHot`, which skipped accounts already present in `s.table`. A follower that never ran the first promote epoch had an empty table, so later transfers used the plain-balance path while shards still held slices.
- Root cause: Escrow membership lived only in the leader that first promoted. Followers recorded committed PROMOTE operations in the epoch log and did not rebuild `escrow.Table` on election.
- Fix: af02760. `Sequencer.BecomeLeader` calls `rebuildEscrowFromLog`, which replays committed `OP_PROMOTE` payments into the table before `promoteHot`. `TestRebuildEscrowFromLogRestoresPromote`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-031: replica digest sorted the whole applied-key table every epoch
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Replicated Calvin at 2k/s with no fault, `bench/results/e4-diag-nofault-20261226T175350Z/`, drained in 2.23s with p99 2.19s even though the load window itself stayed near 2k ok/s. After the digest change, `bench/results/e4-diag-digest-20261226T175511Z/` drained in 16ms with p99 20ms.
- How it was found: No-fault diagnostic after I4 required matching replica digests. `stateDigest` snapshotted `AppliedTable`, sorted every live idempotency key, and hashed each record on every epoch.
- Root cause: The applied-key set grows with the run. Sorting and formatting that set on the executor made digest publication slower than the epoch interval, so apply fell behind even without a fault.
- Fix: af02760. `AppliedTable` keeps a commutative XOR digest updated by `Record` and `Expire`. `stateDigest` writes that digest and the live length. `TestAppliedDigestTracksLiveEntries`.
- Invariant protected: I4
- What I learned:
- Status: resolved

## BUG-032: a frozen leader left EpochStream blocked, and a killed replica stalled the epoch send
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: SIGSTOP of the sequencer leader for 5s, `bench/results/e4-diag-stop-20261226T174854Z/`, completed only 40% of payments, drained in 11s, and failed I3 with tens of thousands of balance mismatches. Calvin replica kill still depended on the sequencer noticing a dead stream. After the stream fix, `bench/results/e4-diag-stop2k-20261226T181119Z/` completed 39998/39998.
- How it was found: Calvin-only stop-leader and replica-kill runs. The frozen leader kept TCP open, so `stream.Send` on the shard result path blocked. The new leader opened a second EpochStream, but the old handler still owned the result loop. `closeEpoch` sent to replicas one after another and failed the epoch if any send failed, so one killed replica stalled every shard.
- Root cause: EpochStream did not cancel the previous stream. Result Send was synchronous, so a stuck predecessor filled the result buffer. The sequencer treated every replica stream as required and never reopened a dropped stream.
- Fix: 2b903ea. A new `EpochStream` cancels the previous handler. Result Send is abortable. `Sequencer.sendEpoch` delivers to replicas together, drops a failed stream, and reconnects; one live replica is enough for a shard. `TestNewerEpochStreamSurvivesStuckPredecessor`, `TestSubmitContinuesAfterReplicaKill`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-033: applied epochs were stamped with the node's current Raft term
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: After an election, a follower that applied a committed entry late stamped that epoch with the new term, while a node that applied the same entry earlier kept the proposing term. Shards then saw two terms for one epoch, or rejected a later stream as stale.
- How it was found: Stop-leader and kill-leader runs after I6 started recording apply terms. `raftseq.Node.apply` set `ep.Term = n.term.Load()` instead of the Raft entry term.
- Root cause: The term on an epoch must be the term that proposed it. Using the applying node's current term makes the same committed entry disagree across replicas after a term change.
- Fix: 2b903ea. `Node.apply` stamps `ep.Term` from `ent.GetTerm()` when that term is set.
- Invariant protected: I6
- What I learned:
- Status: resolved

## BUG-034: repl-cost newest_result picked a durability stats file
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: After a replicated Calvin run, `bench/repl_cost.sh` could select `*.stats.json` as the newest result. That file has fsync counters and no `metrics` object, so the summary step failed even when the run itself wrote a result JSON.
- How it was found: Replication-cost harness review while collecting `bench/results/repl-cost-20261226T184327Z/`. `newest_result` skipped only `.checker.json`. Group-commit writes `epochs.log.N.stats.json` beside each replica log, and those files are newer than the result JSON.
- Root cause: The helper treated every `*.json` except checker output as a run record.
- Fix: 6f9e4b9. `newest_result` also skips `.stats.json`.
- Invariant protected: none (benchmark recording)
- What I learned:
- Status: resolved

## BUG-035: replicated Calvin collapses under overload with elections
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Replicated Calvin wait-account, Zipf 1.2 seed 1, escrow off, sim 1ms fsync, 50% cross-shard, 500µs delay, sustained 26k/s (`bench/results/repl-diag-20261226T191600Z/20261226T192532Z.json`: drain 0.05s, p99 94ms, success ≥ 0.99). 27k/s saturated twice with elections and `not_leader`. 40k/s collapsed to about 2.4k ok/s, success 0.09, drain 20s (`bench/results/repl-cost-20261226T184327Z/20261226T184327Z.json`). At 26k/s each sequencer Raft log recorded about two Persist fsyncs per epoch plus one epoch-log fsync.
- How it was found: Rate sweep and saturation diagnosis in `bench/results/repl-diag-20261226T191600Z/diagnosis.txt` after the Milestone 4 replication-cost grid.
- Root cause: `Sequencer.loop` closed one epoch at a time and waited for Raft commit, apply, epoch-log fsync, and all twelve shard sends. `raftseq.Node.loop` handled Tick and Ready on one goroutine, so persist and apply stalled heartbeats. Under overload, followers timed out and elected, and clients saw `not_leader`.
- Fix: `Store.PersistReady` writes entries and hard state together. `Sequencer.RecordCommitted` writes the checker log without a second fsync. `Sequencer.proposeReplicated` pipelines epochs. `Sequencer.sendEpoch` queues per-peer senders. `Node.tickLoop`, `readyLoop`, and `applyLoop` keep heartbeats off persist and apply. `TestPersistEntriesAndHardStateShareOneFsync`, `TestAppendWrittenSurvivesCloseWithoutPerEpochFsync`, `TestPipelinedEpochsStayInOrder`, `TestSlowPersistDoesNotElectNewLeader`, `TestAsyncSendDoesNotBlockTheNextEpoch`.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-036: each epoch paid two Raft fsyncs and a separate epoch-log fsync
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: At 26k/s, sequencer Raft logs recorded about 263 fsyncs/s and each epoch log recorded about 138 fsyncs/s, with `records_per_fsync` 1.00. Diagnosis counted about two Raft Persist fsyncs per epoch (entry Ready, then hard-state Ready) plus one epoch-log fsync.
- How it was found: Durability stats beside `bench/results/repl-diag-20261226T191600Z/20261226T192532Z`.
- Root cause: etcd Raft often emits entries and the commit HardState in separate Ready messages, and `handleReady` fsynced both. `RecordCommitted` then fsynced `epochs.log` even though the epoch was already durable in the Raft log.
- Fix: `Store.PersistReady` combines entries and hard state in one write and fsyncs only when `Ready.MustSync`. `Sequencer.RecordCommitted` uses `epochlog.Writer.AppendWritten` on a Raft-backed node. Close still syncs the checker file. `TestPersistEntriesAndHardStateShareOneFsync`, `TestCommitOnlyHardStateDoesNotForceFsync`, `TestAppendWrittenSurvivesCloseWithoutPerEpochFsync`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-037: serial epoch release blocked Raft heartbeats under load
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: Replicated Calvin 40k/s zipf seed 1 produced about 20 epochs/s and collapsed with elections. The next epoch could not start until `Propose` and `sendEpoch` returned. `Node.loop` could not Tick while `handleReady` persisted or applied.
- How it was found: `bench/results/repl-diag-20261226T191600Z/diagnosis.txt`.
- Root cause: Epoch proposal, durable apply, and twelve shard sends were serialized. Tick shared a select with Ready handling, so a slow persist or apply delayed heartbeats past the election timeout.
- Fix: `Sequencer.proposeReplicated` allows several epochs in Raft at once. Apply and send stay in epoch order. `sendEpoch` hands each epoch to per-peer senders and does not wait for all twelve replicas; shards still gap-fetch. `Node.tickLoop` runs independently of `readyLoop` and `applyLoop`. `TestPipelinedEpochsStayInOrder`, `TestAsyncSendDoesNotBlockTheNextEpoch`, `TestSlowPersistDoesNotElectNewLeader`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-038: a full shard send queue stalled Raft apply and triggered elections
- Date / milestone: 2026-12-26 / raft-failover
- Symptom: After the pipeline and per-peer senders landed, replicated Calvin zipf seed 1 still sustained 26k/s, but 28k/s saturated with `not_leader` and elections through term 7 (`bench/results/repl-sustain-20261226T205937Z/20261226T210102Z.json`). The checker then timed out dumping shard state.
- How it was found: Sustained-rate sweep after `dd6c7be`. Sequencer logs showed repeated `became leader` during the 10s load window.
- Root cause: `sendEpoch` blocked when a per-peer channel of 256 epochs was full. That stalled `ReleaseCommitted` on the apply loop, filled `applyCh`, and blocked Ready handling, so heartbeats missed the election timeout.
- Fix: `sendEpoch` drops a send when the peer queue is full and the sequencer is still running. The replica gap-fetches. Close still waits for queued sends. `TestFullPeerQueueDoesNotBlockSendEpoch`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-039: persist stalled leader heartbeats and the 100ms election timeout fired under overload
- Date / milestone: 2026-12-28 / raft-failover
- Symptom: Replicated Calvin at 43.5k/s zipf dropped from ok to zero about 400ms into the run. The first election was later, at about 735ms on the earlier run and after heartbeat gaps of 61ms, 119ms, 303ms, then seconds on the diagnosed rerun. Goodput fell to about 2k/s with `not_leader` and `rpc_error`. The longest heartbeat gap observed before the fix was 4104ms.
- How it was found: `RAFT_DIAG=1` dual-loadgen rerun in `bench/results/repl-diag-cpu-20261228T153459Z/overload/`. `applyCh` stayed 0/1024. The sequencer inbox and batch filled first. `persist_max` rose from 1ms to 23ms, then heartbeat gaps passed the 100ms election timeout.
- Root cause: `handleReady` sent Raft messages only after `PersistReady` returned, so a slow fsync held heartbeats. The election timeout was 100ms (10 ticks of 10ms). A full apply queue would also have blocked `readyLoop`; it did not fill on this run, but the send onto `applyCh` was still a blocking wait.
- Fix: On the leader, `handleReady` sends heartbeats and MsgApp while `PersistReady` runs. Followers still persist before they send. Committed entries are applied, and `Advance` runs, only after this node's persist returns. The apply queue is unbounded and `readyLoop` never waits on it. Election timeout is 1s (100 ticks); heartbeat stays 10ms. PreVote stays on. CheckQuorum stays off unless `RAFT_CHECK_QUORUM=1`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-040: the sequencer accepted an unbounded inbox, then elections dropped the payments
- Date / milestone: 2026-12-28 / raft-failover
- Symptom: At 43.5k/s the sequencer inbox grew past what one epoch could drain (inbox 704 and batch 549 within about a second, with inflight still 3/64 and shard senders empty). Payments already accepted later failed as `not_leader` or `rpc_error` once heartbeats lapsed.
- How it was found: Same `RAFT_DIAG=1` 43.5k rerun as BUG-039. `seq diag` showed the inbox and batch as the first queues to fill.
- Root cause: `await` enqueued until the inbox cap of 262144. `proposeReplicated` then blocked on the inflight channel, so the epoch loop stopped draining the inbox. Nothing rejected the overload up front.
- Fix: `Sequencer.overloaded` rejects before enqueue when the inbox holds 2048 payments, inflight epochs are at 64, or the Raft apply backlog is 32. A full inflight channel replies `overloaded` instead of blocking the epoch loop. The load generator treats that reason as a failure and, inside the retry window, sleeps with jitter before another attempt. `TestOverloadedRejectsBeforeEnqueue`.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-041: loadgen started before the 1s election produced a leader
- Date / milestone: 2026-12-28 / raft-failover
- Symptom: A 25k/s zipf run with retries off finished at success 0.906. The first 900ms had zero successful payments and about 23k `rpc_error`s. After the leader appeared, the rest of the window succeeded and p99 stayed at 33ms.
- How it was found: Admission retune probe `bench/results/repl-tune-20261228T161601Z`. Sequencer logs showed the first `became leader` about one second after listen. The timeline's first nine 100ms buckets had `ok: 0`.
- Root cause: Election timeout is 1s. `bench_start_sequencer` returned once each replica accepted TCP, and loadgen started immediately. With `RETRY_WINDOW=0s` every payment before the first leader failed.
- Fix: `bench_wait_leader` polls `leaderaddr` for up to 5s after the three sequencers listen. `run.sh` and `dual_loadgen_ceiling.sh` both start sequencers through that path.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-042: admission limits left accepted payments queued for seconds
- Date / milestone: 2026-12-28 / raft-failover
- Symptom: With inflight 64, inbox 2048, and apply backlog 32, a 28k/s zipf run could still push accepted p99 into seconds. Shrinking inflight to 12 and the inbox check to 1024 was not enough: the inbox channel stayed at 262144, the inflight token was released when an epoch committed rather than when shards replied, and concurrent Submit calls could all pass the length check before any of them enqueued.
- How it was found: Tune probes in `bench/results/repl-tune-20261228T161804Z` and `repl-tune-20261228T162235Z`. 28k zipf seed 1 drained in about 9s with accepted p99 around 8s and only one election.
- Root cause: The queues that hold a client's wait were not hard-capped. Shard-acked epochs stayed in `waiting` after the Raft inflight slot was freed, and nothing counted payments already accepted but not yet answered.
- Fix: Inbox capacity is 1024. Admission rejects at 12 in-flight Raft epochs, 12 epochs waiting on shards, apply backlog 8, or 1024 accepted payments not yet answered. The outstanding count is reserved before enqueue and released when the payment is answered or dropped. At 37.5k/s zipf seed 1, accepted p99 was 81ms.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-043: coordinator recovery forced writes that presumed abort does not need
- Date / milestone: 2026-12-29 / twopc-lean-recovery
- Symptom: Wait-die 2PC with escrow on main no longer reaches the Milestone 3 headline. That headline sustained Zipf 16k/s at p99 49.6ms. On the current recovery path, Zipf 5k/s already misses the sustain bar and Zipf 10k/s saturates.
- How it was found: Milestone 5 2PC low-load reruns, then a Milestone 3 headline-config rerun on adaptive-epochs (`bench/results/m5-2pc-m3cfg-20261230T010134Z`).
- Root cause: Coordinator recovery wrote a forced prepare record before every cross-shard prepare, and a forced ack after every commit. Prepared-lock inquiry also queried the coordinator after 200ms, inside normal hold time under load. Presumed abort only needs the commit decision to be durable. A crash before that decision is abort. The prepare record was how recovery found in-doubt transactions.
- Fix: No forced coordinator write before prepares. The commit decision stays forced before commits are sent. The ack record is written without its own sync. Recovery used to find in-doubt transactions from the prepare records. Those records are gone, so recovery now resends durable commits, then lists prepared locks on the shards and presumed-aborts any prepare that has no commit decision. New transfers wait until that scan finishes, so recovery cannot abort a live prepare. Inquiry waits 1s, backs off, keeps one in-flight query per transaction, and stops when Commit or Abort arrives. Shard PREPARED stays durable before voting yes.
- Invariant protected: I2
- What I learned:
- Status: resolved

## BUG-044: coordinator recovery presumed-aborted another coordinator's prepares
- Date / milestone: 2026-12-30 / twopc-lean-recovery
- Symptom: Restarting one coordinator could abort prepares owned by the other coordinator, including transactions whose commits were still in flight.
- How it was found: Safety review of presumed-abort recovery after the seed-3 diagnosis. `ListPrepared` returns every yes-vote on the shard.
- Root cause: Recovery treated every prepared lock with no commit in this coordinator's log as an orphan. Transaction ids are tagged `c0-N` / `c1-N`, but recovery ignored the tag. This bug has been on main since Milestone 4 (`daf4b3d`).
- Fix: Recovery presumed-aborts only transactions whose id is owned by this coordinator. Prepares owned by the other coordinator are left for that coordinator or its own recovery.
- Invariant protected: I2, ATOMIC
- What I learned:
- Status: resolved

## BUG-045: inquiry treated a non-owner "unknown" as the end of the search
- Date / milestone: 2026-12-30 / twopc-lean-recovery
- Symptom: A prepared lock could keep waiting, or act on the wrong coordinator, because the first coordinator to answer "unknown" stopped the query.
- How it was found: Same safety review. `askCoordinator` returned `"unknown"` on the first unknown answer.
- Root cause: Inquiry asked coordinators in address order and treated any unknown as authoritative. A non-owner does not know the transaction. This bug has been on main since Milestone 4 (`daf4b3d`).
- Fix: Inquiry asks the owning coordinator named by the transaction id. Unknown from a non-owner does not stop the search.
- Invariant protected: I2
- What I learned:
- Status: resolved

## BUG-046: a live abort was invisible to QueryTxn and could stop after 10s
- Date / milestone: 2026-12-30 / twopc-lean-recovery
- Symptom: After wait-die death, a failed prepare, or a canceled prepare, QueryTxn still answered "unknown". Live Abort also gave up after 10s, which could leave a lock held.
- How it was found: Safety review of the abort path. The live coordinator remembered `"prepare"` and never recorded `"abort"`.
- Root cause: The abort decision lived only in the Abort RPCs. Inquiry could not learn abort, and a 10s abort timeout could abandon the release. This bug has been on main since Milestone 4 (`daf4b3d`).
- Fix: The coordinator records `"abort"` in `decided` before sending Abort, refuses to commit that transaction afterward, and retries live Abort until the shard answers.
- Invariant protected: I2, ATOMIC
- What I learned:
- Status: resolved

## BUG-048: prepared-lock holds recorded no transaction timeline
- Date / milestone: 2026-12-30 / twopc-lean-recovery
- Symptom: A 4.17s shard-0 hold on the lean-recovery seed-3 run could not be tied to a transaction. `holds.json` stored only the maximum and the total.
- How it was found: Seed-3 diagnosis on `twopc-lean-recovery`. Shard prepare and commit logs have no timestamps.
- Root cause: Hold recording kept durations only. The events that make up a hold were not written down.
- Fix: Each shard records the longest hold with txn id and timestamps for prepare received, PREPARED durable, vote sent, commit or abort received, and release. Holds of 100ms or more are kept as well. The coordinator ack record carries decision-durable and commit-sent timestamps.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-047: the 2PC checker did not pair debit with credit
- Date / milestone: 2026-12-30 / twopc-lean-recovery
- Symptom: A debit without its credit, or a credit without its debit, was only visible if I2's total moved. The checker did not pair the two sides of a cross-shard commit.
- How it was found: Safety review of `cmd/check` in 2PC mode. I3 said I2 covers conservation; I5 only checked per-shard double applies.
- Root cause: No invariant grouped committed shard-log records by transaction id. This gap has been on main since Milestone 4, when 2PC shard logs started recording commit keys.
- Fix: ATOMIC pairs every cross-shard commit by txn id and requires exactly two sides. The checker fails a half-applied transaction even if some other error left the total unchanged.
- Invariant protected: ATOMIC
- What I learned:
- Status: resolved

## BUG-049: Zipf 16k seed 3 collapsed after prepared-lock inquiry started
- Date / milestone: 2026-12-30 / twopc-lean-recovery
- Symptom: After lean durability (`2ae42a0`), Milestone 3 headline Zipf 16k seed 3 still saturated. A rerun on `2ae42a0` had success 0.861, p99 28.9s, and p99 first crossed 100ms at 1.9s, just after the 1s inquiry timeout. Seeds 1 and 2 on the earlier lean headline drained.
- How it was found: Seed-3 bisect from good `ed6de06` to bad `af02760`. First bad commit `daf4b3d`. Parent `2e59d9d` drained seed 3 at p99 17.1ms. Lean recovery removed the forced prepare and ack writes from `daf4b3d`, and seed 3 still failed.
- Root cause: `daf4b3d` left prepared-lock inquiry on the live path. Inquiry asked coordinators in address order and stopped at the first `"unknown"`. A live abort was not recorded in `decided`, so QueryTxn answered `"unknown"` after wait-die death. Live Abort also gave up after 10s. Those bugs have been on main since Milestone 4 (`daf4b3d`). Commit and Abort already shared the Prepare queue on Milestone 3 and on `2e59d9d`; `daf4b3d` did not introduce that queue. After the safety fixes, Zipf 16k seed 3 drained at p99 26.0ms. Hold traces on that run show the longest hold waiting for Commit, with release within about 1ms of Commit arrival.
- Fix: Inquiry asks the owning coordinator. A live abort is recorded before Abort is sent, and Abort retries until the shard answers. No durability rule changed. Earlier results that used the affected 2PC path: Milestone 4 E4 2PC numbers (`bench/results/e4-20261228T160011Z`, 2PC ok p99 0.09–0.15s) and adaptive-epochs 2PC low-load numbers (`bench/results/m5-2pc-lowload-20261229T175329Z`, `bench/results/m5-2pc-m3cfg-20261230T010134Z`).
- Invariant protected: I2, ATOMIC
- What I learned:
- Status: resolved

## BUG-050: seed-3 bisect I5 failures were a cross-shard key counted twice
- Date / milestone: 2026-12-30 / twopc-lean-recovery
- Symptom: The Zipf 16k seed-3 bisect runs on `daf4b3d` and `0f5157b` failed I5: `key "3-1" applied twice (shard 1)` and `key "3-17" applied twice (shard 1)`. I2 totals still matched.
- How it was found: Recheck of those bisect checker files against the shard logs in `bench/results/bisect-seed3-daf4b3d-20261230T152851Z` and `bench/results/bisect-seed3-0f5157b-20261230T152608Z`.
- Root cause: No retry or recovery path re-applied a committed transfer. Key `3-1` is txn `c0-3`, committed once on shard 0 and once on shard 1. Key `3-17` is txn `c0-10`, committed once on shard 0 and once on shard 1. `daf4b3d` already made Commit idempotent by txn id. The checker on those commits counted each client key once across every shard, so the payee's copy of a cross-shard key looked like a second apply. BUG-024 recorded the same false positive. The per-shard I5 fix is `fcdc712`, which is on main and on this branch. The bisect built the checker from the commit under test, so `daf4b3d` and `0f5157b` still ran the global count. `0f5157b` is before `fcdc712`.
- Fix: I5 keys on `(shard, key)`. `TestOldGlobalI5FlagsCrossShardKey` reproduces the old count. `TestRetriedAndInquiryCommitApplyOnce` retries Commit after the shard has committed and races a live Commit with an inquiry-driven Commit; each side applies once and per-shard I5 passes.
- Invariant protected: I5
- What I learned:
- Status: resolved

## BUG-051: adaptive epoch close left rebalance requests unlogged
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: `TestOnModeRebalancesAndTheLogReplaysToTheSameState` left shard 1's hot-account slice at 200. The expected rebalance to 450 never arrived.
- How it was found: `go test ./internal/sequencer/` after the adaptive epoch-close change.
- Root cause: A rebalance request is queued after the payment epoch has already closed. The old 5 ms ticker flushed that sequencer-only batch. The adaptive loop closed an epoch only when the client batch was non-empty, so the rebalance stayed in `sysOps`.
- Fix: 875685eb0ca5bd9ff5ae5f52098f6d005662212d. An empty client batch still closes once the minimum epoch gap has passed and a sequencer operation is waiting.
- Invariant protected: I3
- What I learned:
- Status: resolved

## BUG-052: adaptive epochs shrank the 5 ms admission and dedupe windows
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: E4 at 2k/s still drained and passed the checker on most runs, but Calvin uniform seed 2 finished at success 0.766 with 18668 `overloaded` rejections, and the Calvin-only shard-replica kill finished at success 0.623 with 15069 `overloaded` rejections and 11 unknown outcomes. Zipf seed 1 logged 30292 epochs in 40s, about 1.3 ms each, against 7573 epochs on the previous fixed-epoch E4 run.
- How it was found: `PHASE=all ./bench/e4.sh` on commit `ada0692`, results in `bench/results/m5-e4-20261228T195309Z`.
- Root cause: Admission still rejected at 12 in-flight epochs and 8 apply-backlog epochs, which covered about 60 ms and 40 ms at a 5 ms epoch and only about 16 ms and 11 ms once epochs closed near the 1 ms minimum gap. The default dedupe window of 4000 epochs likewise fell from 20s to about 5s, below the 10s retry window. The load generator still checked that window against `--epoch-ms=5`.
- Fix: d6932ba6f6b5c5c3ce2a2911f1497db79ffa2785. In-flight and apply-backlog caps now cover 60 ms and 40 ms at the minimum epoch gap. The default dedupe window is 20000 epochs, and the load generator checks it against a 1 ms epoch.
- Invariant protected: I5
- What I learned:
- Status: resolved

## BUG-053: size-target close followed accepted arrivals and shrank under overload
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: Replicated Zipf seed 1 at 27k/s finished at 22212 ok/s, success 0.823, p99 107 ms, with 47849 `overloaded` rejections. The run logged 3208 epochs in 10s, about 69 payments each. The milestone 4 fixed-epoch run at the same point logged 1881 epochs and sustained 26978 ok/s.
- How it was found: Replicated sustain check on commit `d6932ba`, `bench/results/m5-repl-sustain-20261228T205537Z`.
- Root cause: The size target used the rate of payments that entered the epoch loop. Admission rejects never entered that loop, so a burst of `overloaded` replies lowered the estimated rate, shrank the next batches, and raised epochs per second. The smaller epochs kept the replicated path overloaded.
- Fix: d2ae6873a3d5f225705c6b8883a5aa936eaa33fd. The size target now uses every Submit arrival, including payments admission rejects.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-054: 1 ms admission caps stayed wide after epochs returned to 5 ms
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: After BUG-053, replicated Zipf seed 1 at 27k/s improved to 25428 ok/s, success 0.942, p99 85 ms, with 15688 `overloaded` rejections and 2260 epochs. Milestone 4 sustained that point at 26978 ok/s and p99 46 ms with 1881 epochs.
- How it was found: Recheck `bench/results/m5-repl-sustain-recheck-20261228T205843Z` on commit `d2ae687`.
- Root cause: BUG-052 raised the in-flight cap from 12 to 60 and the apply-backlog cap from 8 to 40 so 1 ms epochs still covered 60 ms and 40 ms. At 27k/s epochs were about 4.4 ms, so those wide caps let the replicated pipeline run deeper than the milestone 4 limits that kept p99 near 46 ms.
- Fix: a7dedbf0afb0ad527cb6d70aa66e0f6fd872cc6f. Admission caps now follow the latest epoch-close interval, so they return to 12 and 8 when closes are again about 5 ms apart.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-055: size-target close copied the offer window on every payment
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: After BUG-054, replicated Zipf seed 1 at 27k/s logged 1981 epochs, close to the milestone 4 count of 1881, but still finished at 25225 ok/s, success 0.935, p99 72 ms, with 17583 `overloaded` rejections.
- How it was found: Recheck `bench/results/m5-repl-sustain-recheck-20261228T210154Z` on commit `a7dedbf`.
- Root cause: Every inbox arrival copied the 20 ms offer window under a mutex so the size target could read the offered rate. At 27k/s that copy ran on the epoch loop for every payment and contended with Submit.
- Fix: 586448e7816a4c4d0269d3da8e12fb63366766b3. The offered rate is stored in an atomic and read without copying the window.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-056: idle close fired while payments were still queued
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: Replicated Zipf seed 1 at 27k/s logged 2969 epochs and finished at 24542 ok/s, success 0.909, p99 76 ms, with 24533 `overloaded` rejections. The same machine on `main` sustained that point at 26995 ok/s, p99 35 ms, success 1.0, with 1900 epochs.
- How it was found: Adaptive recheck `bench/results/m5-repl-sustain-recheck-20261228T210706Z` and main control `bench/results/m5-repl-control-main-20261228T210903Z`.
- Root cause: Idle close used the time since the epoch loop last dequeued a payment. Under load the loop can spend more than 200 µs proposing an epoch while new payments sit in the inbox, so the next dequeue treated a busy epoch as idle and closed a short batch.
- Fix: 61f41efac0a16f36f662da50b032489f7790c22d. Idle close now also requires an empty inbox.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-057: replicated 27k/s still closed short epochs
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: After BUG-056, replicated Zipf seed 1 at 27k/s logged 3063 epochs, mean 78 payments, and finished at 23863 ok/s, success 0.884, p99 81 ms. Unreplicated adaptive 27k/s on the same commit sustained 26996 ok/s with mean 116 payments per epoch. Main sustained the replicated point at 26995 ok/s with 1900 epochs.
- How it was found: `bench/results/m5-repl-sustain-recheck-20261228T211203Z`, `bench/results/m5-unrepl-recheck-20261228T211437Z`, and `bench/results/m5-repl-control-main-20261228T210903Z`.
- Root cause: Idle close keyed off the last dequeue, and every Submit rebuilt the 20 ms offer window under a mutex. On the replicated path the loop fell behind, idle and size close fired on short batches, and the extra epochs kept the run overloaded. A later close-reason run showed the remaining miss: at 25k–34k offered, 531 of 862 closes were idle closes after 200–400µs pauses, with batches well below the size target. Those pauses are normal under load, and each short epoch adds Raft and apply work until admission rejects.
- Fix: 57e747145880cacf3cd6622ed7bf24f65d1933a0. Above 15k offered arrivals, the idle gap grows from 200µs to 2ms, so a short pause no longer closes a high-rate epoch. Low-load idle close is unchanged.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-058: dedupe window shrank with shorter epochs
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: Idempotency keys expired after a count of epochs. Adaptive close can emit an epoch every 1ms, so a window sized in epochs covers less real time than the same count at 5ms. A slow retry could then miss the stored result and apply again.
- How it was found: Review of the E4 fix on adaptive-epochs. The branch default was 20000 epochs, which is 20s only while epochs stay at the 1ms minimum gap.
- Root cause: `AppliedTable.Expire` dropped keys by epoch number. Epoch length is no longer fixed, so an epoch count is not a retention bound.
- Fix: Sequencer shards expire keys after 20s of logged epoch close time, at least as long as the Milestone 4 window of 4000 epochs at 5ms. A retry after 20s at 1ms epochs returns the stored result.
- Invariant protected: I5
- What I learned:
- Status: resolved

## BUG-059: admission caps were still epoch counts
- Date / milestone: 2026-12-28 / adaptive-epochs
- Symptom: In-flight and apply-backlog limits were epoch counts scaled from a live gap. The configured values changed meaning when epoch length changed, even though the Milestone 4 limits were 12 in flight and 8 of apply backlog at 5ms.
- How it was found: Review of the E4 fix on adaptive-epochs.
- Root cause: Admission compared queue lengths with epoch-count caps derived from 60ms and 40ms windows.
- Fix: Admission limits are 1024 queued payments, 1024 outstanding payments, 60ms of in-flight epoch work, and 40ms of apply backlog. At 5ms epochs those windows are 12 and 8, the Milestone 4 values.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-060: 2PC key expiry scanned the whole map on every commit
- Date / milestone: 2026-12-30 / adaptive-epochs
- Symptom: On this branch, wait-die 2PC with escrow saturated at Zipf 10k/s and 16k/s, with p99 of tens of seconds and prepared-lock holds of 13–48s. The same Zipf seed 2 points on `4ddebb9` drained at p99 12.50ms and 19.78ms. 1k/s and 5k/s on this branch still drained.
- How it was found: Zipf seed 2 crossover `bench/results/m5-2pc-crossover-20261230T224901Z`. Headline and low-load harnesses both collapsed on this branch. The `4ddebb9` controls drained. Hold traces showed a prompt vote and a multi-second wait for commit or abort.
- Root cause: Adaptive epochs raised `exec.DefaultDedupeEpochs` from 4000 to 20000. 2PC uses that constant as its commit-sequence window. `recordKey` then scanned every live key on every commit and deleted the expired ones. At 10k/s and above the single-threaded shard executor fell behind, commits queued, and prepared locks stayed held.
- Fix: c5fea10e4d9eae84e875b0713d69408c48504097. `recordKey` appends each key to a commit-order queue and pops expired entries from the front.
- Invariant protected: I5
- What I learned:
- Status: resolved

## BUG-061: 2PC retention was a commit count tied to Calvin's epoch constant
- Date / milestone: 2026-12-30 / adaptive-epochs
- Symptom: After BUG-060, 2PC still remembered a key for 20000 later commits on that shard. That count is not a duration, and it changed when adaptive epochs raised `DefaultDedupeEpochs` from 4000 to 20000. Milestone 3's real-time retention was 20s.
- How it was found: Review of the 2PC dedupe window before the knee reproduction. `run2PC` set `dedupe` from `exec.DefaultDedupeEpochs`, and expiry compared commit sequence numbers.
- Root cause: 2PC reused Calvin's epoch-count constant as a commit-sequence window. Calvin's epoch length is not 2PC's clock, so the retained real time moved with offered rate and with the epoch constant.
- Fix: 565656c5be9dfe1c565b5c9160ea9136cc9c6c2e. 2PC expires a key after 20s of wall time, independent of Calvin's epoch length.
- Invariant protected: I5
- What I learned:
- Status: resolved

## BUG-062: adaptive epochs closed early at high load with fast syncs
- Date / milestone: 2026-12-31 / adaptive-epoch-hysteresis
- Symptom: Calvin uniform sim 1ms sustained 42k/s. The same path with fixed 5ms epochs sustained at least 50k/s. At 42k/s some adaptive epochs closed in about 2.3ms, even though the median gap stayed near 5.0ms.
- How it was found: Headline remeasurement and the fixed-epoch control on PR #10, `bench/results/headline-calvin-fixed5-20270101T002459Z`.
- Root cause: At high load the size target is about one 5ms batch. Payments that queued during the previous 1ms fsync filled that target before the epoch had been open for 5ms, so some epochs closed early and raised the epoch rate. The 3ms path could not close that early because the minimum gap is applied after the longer fsync.
- Fix: 8413b4bd37f535bad55d980ba50b2c2802661fc3. Above 15k offered arrivals per second, idle and size closes stay off and the epoch closes at the 5ms cap. The mode turns off only below 12k/s, so it does not flip every epoch. Epoch boundaries are still chosen by the sequencer and written to the log.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-063: high-load cap measured from epoch open stretched 5ms epochs
- Date / milestone: 2027-01-01 / adaptive-epoch-hysteresis
- Symptom: After BUG-062, Calvin Zipf sim 1ms sustained 70k/s, down from 90k/s. Epochs closed every 6.1ms. Uniform 40k/s seed 1 then stalled for 21s and finished at success 0.973 with 16149 `overloaded` rejections.
- How it was found: `bench/results/hysteresis-calvin-20270101T034451Z` on commit `2fca9fd`.
- Root cause: High-load mode waited for the 5ms cap from the moment the epoch opened. The next epoch opens only after the previous fsync returns, so a 1ms fsync made every epoch about 6.1ms. The fixed-epoch control that sustained uniform 50k/s closed 5ms after the previous close stamp.
- Fix: 6bd71cbaa6c727b838f79bb9aa1b8d9e9db7df66. High-load epochs close 5ms after the previous close stamp, the same wall clock as `--fixed-epochs`.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-064: Raft bootstrap peer order followed map iteration
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: Each sequencer process built its Raft peer list by ranging `cfg.Peers`. etcd `Bootstrap` writes one conf-change entry per peer in that slice order, so three processes starting together could persist different initial logs.
- How it was found: Stage 0 map-order audit for deterministic simulation. `internal/raftseq/node.go` `Start` ranged the peer map, and etcd `RawNode.Bootstrap` appends conf-change entries in peer-slice order.
- Root cause: Go map iteration order is randomized per process. Bootstrap treats that order as log order, so replica state at first start depended on map iteration.
- Fix: 9c3390276bb644ed9a1006c755b6db4cf53c7399. bootstrapPeers sorts peer ids before StartNode.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-065: a torn last log record failed recovery
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: A crash that left a partial last record made Raft, epoch-log, and durable-log replay return an error instead of loading the durable prefix.
- How it was found: Stage 0 fault-model review. `raftstore.replay`, `epochlog.ReadAll`, and `durablelog.ReadAll` treated a short last read as a hard error.
- Root cause: Recovery required every record to be complete. A crash can tear the last write, and that incomplete tail is not durable.
- Fix: 14961bd7bbbab0eccdb92c06e8a139c54d324b0d. replay keeps the durable prefix and truncates the torn tail.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-066: Raft restart restored empty voter membership
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: After a sequencer process restarted from its Raft log, `Status` showed no voters. A follower restart could still leave a two-node majority running, but a full cluster restart could not elect.
- How it was found: Stage 1 follow-up classification. `raftstore.InitialState` returned `MemoryStorage` snapshot ConfState, which stays empty because this store never snapshots. `TestOpenRestoresBootstrapConfState` and `TestRestartKeepsCommittedEpochsAndMembership` fail on main.
- Root cause: etcd restores membership from `Storage.InitialState` ConfState. Bootstrap conf-change entries were persisted, but ConfState was never rebuilt from those committed entries.
- Fix: 1b925827c2a10a1ce0baa73eff472e468b1659f0. InitialState rebuilds ConfState from committed conf-change entries.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-067: Raft restart redelivered already committed epochs
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: A restarted sequencer applied its committed Raft entries again, rewrote epoch numbers from an empty in-memory list, and released those epochs to shards a second time.
- How it was found: Stage 1 simulation restart. Main `Start` left `raft.Config.Applied` at 0, so `RestartNode` returned every committed entry. Stage 1 set Applied from HardState commit, which stopped redelivery, but production still had to reload the committed epoch list.
- Root cause: etcd does not return entries at or below Applied. Leaving Applied unset makes restart look like a fresh state machine. The sequencer never restored `n.committed` from the durable log.
- Fix: 1b925827c2a10a1ce0baa73eff472e468b1659f0. NewCore sets Applied from HardState commit, and Start restores committed epochs without releasing them again.
- Invariant protected: I3, I5
- What I learned:
- Status: resolved

## BUG-068: Raft invariant panics were silent
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: etcd `Panicf` for an impossible commit index returned without crashing. A restarted follower could then slice-panic later, or continue with a corrupt log.
- How it was found: Stage 1 simulation restart. Main `quietLogger.Panic` and `Panicf` were empty. `TestQuietLoggerPanicfPanics` fails on main.
- Root cause: The production Raft logger discarded panic methods, so Raft invariant checks could not stop the process.
- Fix: 1b925827c2a10a1ce0baa73eff472e468b1659f0. `quietLogger.Panic` and `Panicf` panic. The behavior landed in Stage 1; this commit adds the main-failing regression test.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-069: Calvin checker counted every replica dump toward I2
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: Seed 1 failed I2 with twice the expected cents. The cluster had two replicas per shard, and the checker summed every dump.
- How it was found: `TestCalvinSameSeedRepeatsTheSameTrace`. Classification: (c) simulator or harness.
- Root cause: Production `cmd/check` evaluates one replica slice at a time, then I4. The Calvin harness passed every replica dump to `EvaluateSequencer`.
- Fix: 206cd914fd2c44c2e4633119755c7413ad3e3281. Check each replica slice, then I4.
- Invariant protected: I2
- What I learned:
- Status: resolved

## BUG-070: Calvin heal window was shorter than an election
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: Seed 8 committed no epochs. The Raft group had not elected before the campaign ended.
- How it was found: `TestCalvinCampaignThousandSeeds`. Classification: (c) simulator or harness.
- Root cause: ElectionTick is 100. The first Calvin heal window was 80 ticks, shorter than Stage 1's 500-tick bound.
- Fix: 206cd914fd2c44c2e4633119755c7413ad3e3281. Heal for 500 ticks, matching Stage 1.
- Invariant protected: liveness
- What I learned:
- Status: resolved

## BUG-071: Calvin decision exchange stopped before delayed decisions arrived
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: Seed 54 stalled on epoch 1. Decisions were still queued when the apply round limit expired.
- How it was found: `TestCalvinCampaignThousandSeeds`. Classification: (c) simulator or harness.
- Root cause: A dropped decision was held, and a large uncommitted inbox made epoch 1 hundreds of payments. The apply loop also exited with queued decisions still undelivered.
- Fix: 206cd914fd2c44c2e4633119755c7413ad3e3281. Delay a dropped decision only once, cap the simulated epoch at 32 payments, and keep applying until every replica finishes.
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-072: Calvin drain left offered payments without an outcome
- Date / milestone: 2027-01-01 / deterministic-sim
- Symptom: Seed 206 ended with an unacked payment, then with a liveness bound miss after the drain ticks.
- How it was found: `TestCalvinCampaignThousandSeeds`. Classification: (c) simulator or harness.
- Root cause: The post-heal drain proposed only 20 batches of 32, and those extra ticks were counted against the 500-tick liveness bound.
- Fix: 206cd914fd2c44c2e4633119755c7413ad3e3281. Check liveness at the end of the heal window, then drain remaining payments.
- Invariant protected: liveness
- What I learned:
- Status: resolved



