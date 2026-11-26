# Raw measurements

These files are inputs to `report/REPORT.md`, not temporary runtime data:

- `failures_results.json`, `events_results.json`, and `integration_cleanup.json`
  record recovery, event delivery, and cleanup checks.
- `load_results.json` and `snapshots_{fifo,fair}_seed*.csv` contain the three seeded
  FIFO/fair load runs and their timestamped scheduler samples.
- `contention_results.json`, `sustained_results.json`,
  `sustained_fairness_results.json`, and their matching `snapshots_*.csv` files cover
  backlog contention and sustained-load scenarios.
- `rejection_results.json` and `snapshots_rejection.csv` cover queue overflow.
- `real_llm_results.json` and `example_summary.md` are the authenticated
  arXiv/DeepSeek run and its complete output.

Run `make report` to reproduce simulated measurements, `make exp-real-llm` for the
real run, and `make report-gen` to regenerate the report from these artifacts.
