# Milestone 4 post-fix results

Commit `688ad6b4b7693279fad1c8791085fc38d43f39c1`, dirty false, unless noted.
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

## Overload curve, Zipf seed 1, dual load generators

Goodput is combined ok / 10s. p50 and p99 are the worse generator's successful-payment latency.

| offered | goodput | success | ok p50 ms | ok p99 ms | elections | directory |
|---:|---:|---:|---:|---:|---:|---|
| 27000 | 26215 | 0.9696 | 14.7 | 87.9 | 1 | `bench/results/repl-overload-postfix-27000-20261228T174051Z` |
| 33750 | 23699 | 0.6996 | 31.7 | 466.4 | 1 | `bench/results/repl-overload-postfix-33750-20261228T173546Z` |
| 40500 | 20453 | 0.5042 | 36.9 | 725.0 | 1 | `bench/results/repl-overload-postfix-40500-20261228T173720Z` |
| 54000 | 28809 | 0.5328 | 43.9 | 131.6 | 1 | `bench/results/repl-overload-postfix-54000-20261228T173904Z` |

1.5x goodput is 20453 / 27000 = 75.8% of the sustained rate, under the ~80% bar.
2.0x goodput is 28809 / 27000 = 106.7%.
No leader change after the startup election on these four runs.

## Correctness

- E4: `bench/results/e4-20261228T160011Z`, 12/12 drained, checker pass, commit `2fed12c`, dirty false.
- Calvin-only faults: `bench/results/e4-calvin-20261228T161402Z`, 2/2 drained, checker pass, commit `2fed12c`, dirty false.
