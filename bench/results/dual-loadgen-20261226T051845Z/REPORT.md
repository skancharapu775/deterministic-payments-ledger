# Dual loadgen seed 3 (sim 1ms, escrow off)

Calvin wait-account, hashed Zipf 1.2, 50% cross-shard, 500µs delay, retries off, two loadgens splitting offered rate (generator seeds 3 and 4), hot balances from seed 3, 15s + `MAX_DRAIN=20s`, AC power, lid open. Escrow off only.

Sustained means status drained, drain < 1s, p99 < 100ms, success ≥ 0.99. `max_p99` is the max of the two generators, not a merged histogram.

| Offered/s | Max drain | Max p99 | Success | Loadgen CPU (each) | Sequencer CPU | Sustained |
|---|---|---|---|---|---|---|
| 60k | 0.008s | 10.8ms | 1.0 | 147% / 144% | 204% | yes |
| 80k | 0.007s | 13.9ms | 1.0 | 172% / 170% | 240% | yes |

Raw rows: `points.jsonl`. Per-run JSON under this directory.
