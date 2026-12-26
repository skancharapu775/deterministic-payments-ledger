# Simulated fsync sweeps (`sim-fsync-20261226T013259Z`)

Apple M5, 4 shards, hashed placement, Zipf 1.2 (and uniform), 50% cross-shard, 500µs inject delay, retries off, 15s windows, `MAX_DRAIN=20s`, AC power. Per-node logs use `--fsync=sim` with independent 1ms or 3ms sleeps (overlap across shards). Summaries: `points.jsonl` (469 lines after sweep + E2).

## Headline capacities (all three seeds must sustain)

| Mode | sim 1ms | sim 3ms |
|---|---|---|
| Calvin wait-account escrow-off zipf | **40k/s** (seeds 1–3) | **40k/s** |
| Calvin wait-account escrow-on zipf | **40k/s** | **40k/s** |
| Strongest 2PC zipf (wait-die escrow-on) | **16k/s** | **6k/s** (seed 2 knee) |

2PC no-wait zipf fails at **1k/s** on all seeds; wait-die escrow-off zipf reaches **8k–30k** depending on seed.

## E2 false rejections (sim 1ms, 500/s, Zipf, seeds 1–3)

Rate chosen below every sim-1ms sweep knee (`compute_sim_e2_rate.py` → 500/s).

| Escrow | false rejection rate (per seed) | success rate |
|---|---|---|
| `static` | 8.9–11.4% | ~0.89–0.91 |
| `static-periodic` | 0–0.03% | ~1.0 |
| `on` | 0.01–0.08% | ~1.0 |

## Caveats

- Simulated 1ms per log is **faster** than this Mac’s measured single-log `F_FULLFSYNC` (~3ms p50).
- One loadgen tops out near **40k/s** offered; dual loadgen (see `dual-loadgen-20261226T045955Z`) is needed above that under sim 1ms.
- Incomplete artifact dirs from stalled runs (e.g. `20261226T023316Z`) are kept for audit; superseding points are in `points.jsonl`.

Run `python3 summarize.py points.jsonl` for the latest roll-up.