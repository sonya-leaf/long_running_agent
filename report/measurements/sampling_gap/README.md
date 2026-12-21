# Queue sampling intervals

All six primary runs are included in the [report](../../REPORT.md#sampling-and-interpretation).
The chart uses dashed segments when consecutive scheduler observations are
more than four seconds apart. Four intervals crossed this threshold.

| Trace | Last sample before gap (s) | Next sample (s) | Gap (s) | Queue before | Queue after |
| --- | ---: | ---: | ---: | ---: | ---: |
| [FIFO, seed 1](../literature_summary/snapshots_fifo_seed1.csv) | 44.35 | 60.26 | 15.91 | 45 | 121 |
| [Round robin, seed 1](../literature_summary/snapshots_fair_seed1.csv) | 48.70 | 55.93 | 7.23 | 96 | 130 |
| [Round robin, seed 2](../literature_summary/snapshots_fair_seed2.csv) | 41.38 | 56.04 | 14.66 | 13 | 129 |
| [FIFO, seed 3](../literature_summary/snapshots_fifo_seed3.csv) | 48.94 | 56.54 | 7.60 | 97 | 131 |

To reproduce the table, subtract adjacent values of `t` in each snapshot
CSV and keep differences above four seconds. Read the corresponding
`queued` values directly from those rows. Each gap spans the end of the
scheduled burst at 52.8 s. The queue could have reached a higher peak
between observations.

The primary wait distributions use `started_iso` minus `created_iso` in the
[per-job records](../literature_summary/README.md#reading-a-load-run).
Every primary job has both timestamps. No sampling interval was filled
in, and the same three seeds contribute to both policies.
