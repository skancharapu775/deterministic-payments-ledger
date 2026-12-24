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
- Root cause:
- Fix:
- Invariant protected: I2
- What I learned:
- Status: open

## BUG-007: 30s loadgen RPC timeout under sequencer saturation
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: At 20k/s with inject-delay 500us, sequencer and 2PC runs report hundreds of thousands of `rpc_error` rejections. All-response latency p50 sits at about 30s (the client deadline). Sequencer mode can fill its Submit inbox (8192) while each RPC stays open until the payer shard reports. Checker retries sometimes see I2/I3 FAIL while payee credits are still draining, then PASS after the backlog clears.
- How it was found: Interrupted `bench/cross_shard_sweep.sh`; partial `bench/results/` rows such as `cross-shard-sequencer seq 50pct d500` (504588 rpc_error) and `2pc 100pct d0` (264999 rpc_error). `internal/sequencer/sequencer.go` wait.left was decremented by result count instead of one per shard batch, so epochs with empty payer-side batches lingered in the waiting map.
- Root cause: The sequencer `rpc_error` storm was head-of-line blocking from one ExchangeChecks RPC per cross-shard payment, not the 30s client deadline itself. After batching decisions, a 5s diagnostic at 20k/s, 50% cross-shard, inject-delay 500us completed 99814/99814 transfers with no rejections. The wait.left counter tracks remaining payment results, and empty shard batches correctly subtract zero. 2PC saturation at high cross-shard rates is a separate baseline result.
- Fix: 318d3bb3f5f4bf29b0ea4aeacf3dacf38b4d867a
- Invariant protected: I1-I3
- What I learned:
- Status: resolved

## BUG-006: loadgen histogram is updated without synchronization
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: The race detector reports concurrent reads and writes inside hdrhistogram while open-loop request goroutines record latency. Percentiles from a run can be wrong or the process can panic.
- How it was found: `go test -race -count=1 ./internal/loadgen/`, TestOpenLoopSchedulesManyRequests. The race is on `hist.RecordValue` in `internal/loadgen/loadgen.go`.
- Root cause: Request goroutines called RecordValue on one histogram with no lock. hdrhistogram mutates internal counts and is not concurrency-safe.
- Fix: 1d7910f983973231e81154c056d2a65e89115c6b
- Invariant protected: none
- What I learned:
- Status: resolved

## BUG-007: per-payment cross-shard decisions cause head-of-line blocking
- Date / milestone: 2026-12-24 / cross-shard-sequencer
- Symptom: In sequencer mode each cross-shard payment sends one ExchangeChecks RPC. The payee shard waits once per such payment, so one network wait sits on the head of the epoch. A first sweep at 20k/s with inject-delay 500us showed sequencer throughput collapsing and client timeouts once cross-shard traffic rose (see `bench/results/20261224T155748Z.json` and `bench/results/20261224T160002Z.json`). Naive end-of-epoch batching would deadlock: two shards can each wait for a decision the other is still holding.
- How it was found: Design review of sequencer-mode execution, then the interrupted 20k/s cross-shard sweep (`cross-shard-sequencer seq 25pct d500` and `seq 50pct d500`).
- Root cause: Decisions were sent per payment, and the payee executor blocked on each one. Buffering until epoch end without flushing before a wait lets two shards stall on each other.
- Fix: 318d3bb3f5f4bf29b0ea4aeacf3dacf38b4d867a
- Invariant protected: none
- What I learned:
- Status: resolved
