# Seed 3 sampling diagnostics

These are the first two pairs from the current evaluation. Both policies
completed 200 jobs per run. In each pair the FIFO sampler missed the
queue increase during the scheduled burst. The main comparison uses the
third pair for both policies. The [report](../../REPORT.md#which-runs-qualified)
explains the selection rule and the sensitivity check.

| Pair | Summary | FIFO samples | Round robin samples |
| --- | --- | --- | --- |
| First | [Results](pair_1/load_results.json) | [CSV](pair_1/snapshots_fifo_seed3.csv) | [CSV](pair_1/snapshots_fair_seed3.csv) |
| Second | [Results](pair_2/load_results.json) | [CSV](pair_2/snapshots_fifo_seed3.csv) | [CSV](pair_2/snapshots_fair_seed3.csv) |

Each directory contains the corresponding job CSVs. The timing gap affects
the queue trace. The per-job timestamps remain available for calculating
wait percentiles. To reproduce the sensitivity analysis, keep seeds 1 and
2 from the [main comparison](../literature_summary/load_results.json) and
substitute both seed 3 records from one directory at a time.

The repeat used the same Docker image, workload generator, seed and limits.
The test server was restarted before the third pair. The following command
writes a new pair to a separate directory without replacing the main batch.

```sh
docker compose run --rm runner experiments.run_load --both --seeds 3 --output-dir /app/report/measurements/seed3_repeat
```
