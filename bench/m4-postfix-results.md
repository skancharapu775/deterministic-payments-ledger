# Milestone 4 post-fix results

Sustain and correctness numbers below are commit `688ad6b4b7693279fad1c8791085fc38d43f39c1`, dirty false, unless noted.
The 30s overload curve is commit `6b1e8de652b760f2d7e9e5d1fc744abcde712f31`, dirty false.
Result JSON and logs stay in the directories named below. Epoch logs and Raft logs are local bench artifacts.

## Sustain knees

Directory: `bench/results/repl-sustain-postfix-20261228T170353Z`

| payer | seed | sustained rate | ok/s | p99 ms | success |
|---|---:|---:|---:|---:|---:|
| zipf | 1 | 27000 | 26978.2 | 46.1 | 0.9994 |
| zipf | 2 | 28000 | 28084.2 | 32.9 | 1.0000 |
| zipf | 3 | 28000 | 28055.0 | 32.6 | 1.0000 |
| uniform | 1 | 26000 | 25969.2 | 42.1 | 0.9990 |
| uniform | 2 | 24000 | 23968.8 | 42.1 | 1.0000 |
| uniform | 3 | 24000 | 24037.1 | 46.1 | 0.9996 |

All-seed: Zipf 27000, uniform 24000.

## Overload curve, Zipf, dual load generators, 30s, seeds 1-3

Directory: `bench/results/repl-overload-30s-20261228T175603Z`

Goodput is combined ok / 30s. p50 and p99 are the worse generator's successful-payment latency.
Each seed used hot balances from that seed and generators n and n+1.
Every failed payment was an `overloaded` rejection. Leader changes after startup were 0 on every run.

| offered | seed | goodput | success | ok p50 ms | ok p99 ms | leader changes |
|---:|---:|---:|---:|---:|---:|---:|
| 27000 | 1 | 17431.7 | 0.6448 | 15.7 | 745.5 | 0 |
| 27000 | 2 | 13242.7 | 0.4895 | 20.5 | 1422.3 | 0 |
| 27000 | 3 | 16298.9 | 0.6030 | 17.5 | 907.3 | 0 |
| 33750 | 1 | 10615.2 | 0.3143 | 34.2 | 1618.9 | 0 |
| 33750 | 2 | 16305.2 | 0.4824 | 33.3 | 1467.4 | 0 |
| 33750 | 3 | 14335.2 | 0.4245 | 30.0 | 1097.7 | 0 |
| 40500 | 1 | 10537.1 | 0.2600 | 39.0 | 1677.3 | 0 |
| 40500 | 2 | 8431.0 | 0.2077 | 43.5 | 1318.9 | 0 |
| 40500 | 3 | 16987.8 | 0.4192 | 38.3 | 922.1 | 0 |
| 54000 | 1 | 11118.3 | 0.2058 | 52.2 | 1159.2 | 0 |
| 54000 | 2 | 16422.1 | 0.3039 | 47.3 | 1375.2 | 0 |
| 54000 | 3 | 10447.9 | 0.1933 | 49.7 | 1353.7 | 0 |

| offered | goodput mean (range) | success mean (range) | ok p50 mean (range) | ok p99 mean (range) | leader changes |
|---:|---|---|---|---|---:|
| 27000 | 15657.7 (13242.7-17431.7) | 0.579 (0.490-0.645) | 17.9 (15.7-20.5) | 1025.0 (745.5-1422.3) | 0 |
| 33750 | 13751.8 (10615.2-16305.2) | 0.407 (0.314-0.482) | 32.5 (30.0-34.2) | 1394.7 (1097.7-1618.9) | 0 |
| 40500 | 11985.3 (8431.0-16987.8) | 0.296 (0.208-0.419) | 40.2 (38.3-43.5) | 1306.1 (922.1-1677.3) | 0 |
| 54000 | 12662.7 (10447.9-16422.1) | 0.234 (0.193-0.304) | 49.8 (47.3-52.2) | 1296.0 (1159.2-1375.2) | 0 |

Mean goodput is not monotonic: 15658, 13752, 11985, then 12663.
1.5x mean goodput is 11985 / 27000 = 44.4% of the sustained rate.
2.0x mean goodput is 12663 / 27000 = 46.9%.
Both are under the ~80% bar.

## 10s seed-1 pilot

Goodput is combined ok / 10s. These runs are a labeled pilot. The 30s curve is the reported overload result.

| offered | goodput | success | ok p50 ms | ok p99 ms | elections | directory |
|---:|---:|---:|---:|---:|---:|---|
| 27000 | 26215 | 0.9696 | 14.7 | 87.9 | 1 | `bench/results/repl-overload-postfix-27000-20261228T174051Z` |
| 33750 | 23699 | 0.6996 | 31.7 | 466.4 | 1 | `bench/results/repl-overload-postfix-33750-20261228T173546Z` |
| 40500 | 20453 | 0.5042 | 36.9 | 725.0 | 1 | `bench/results/repl-overload-postfix-40500-20261228T173720Z` |
| 54000 | 28809 | 0.5328 | 43.9 | 131.6 | 1 | `bench/results/repl-overload-postfix-54000-20261228T173904Z` |

## Correctness

- E4: `bench/results/e4-20261228T160011Z`, 12/12 drained, checker pass, commit `2fed12c`, dirty false.
- Calvin-only faults: `bench/results/e4-calvin-20261228T161402Z`, 2/2 drained, checker pass, commit `2fed12c`, dirty false.
