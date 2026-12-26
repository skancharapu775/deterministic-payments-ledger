# Dual loadgen ceiling (sim 1ms)

Calvin wait-account, hashed Zipf 1.2, 50% cross-shard, 500µs delay, two loadgens splitting offered rate (seeds 1+2), hot balances seed 1, 15s + `MAX_DRAIN=20s`, AC power.

| Offered/s | Escrow | Wall ok/s | Max drain | Max p99 | Loadgen CPU (each) | Sequencer CPU |
|---|---|---|---|---|---|---|
| 50k | off | 50.0k | 0.007s | 13ms | ~128% | ~180% |
| 50k | on | 50.1k | 0.004s | 10ms | ~130% | ~183% |
| 60k | off | 60.0k | 0.008s | 91ms | ~148% | ~211% |
| 60k | on | 60.0k | 0.007s | 12ms | ~149% | ~206% |
| 80k | off | 80.0k | 0.012s | 33ms | ~170% | ~235% |
| 80k | on | 80.0k | 0.007s | 156ms | ~173% | ~240% |

Raw rows: `points.jsonl`. Per-run JSON under this directory.