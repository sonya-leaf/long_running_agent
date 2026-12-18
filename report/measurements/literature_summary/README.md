# Measurement files

[Report](../../REPORT.md) · [Run instructions](../../../README.md#test-and-reproduce)

The tracked files are sufficient for offline validation. Run `make exp-validate`
from the repository root. `make report-gen` regenerates the Markdown tables
and SVG. Each simulation uses its own registry and scheduler.

| File | Contents |
| --- | --- |
| `failures_results.json` | S0–S9 outcomes, physical attempt numbers by step, measured durations for finished attempts, persisted completion time and publication counts. S5 records the draft hashes before, during and after a worker outage. S5, S6 and S8 have separate restart timing and final records. |
| `events_results.json` | E1–E8 outcomes, race timing, verification of approval correlation and deadline, delivery totals and raw latency samples in seconds. |
| `load_results.json` | FIFO and round robin on each of seeds 1, 2 and 3. Each run names its two CSV files. |
| `rejection_results.json` | HTTP 429 responses under a four-job admission limit. |
| `contention_results.json` | Paired single-burst runs with two execution slots. |
| `sustained_results.json` | Balanced arrivals and work shares under saturation. |
| `sustained_fairness_results.json` | Imbalanced arrivals and progress of minority tenants under saturation. |
| `integration_cleanup.json` | Workflow count remaining on the isolated integration queue after teardown. |
| `live_search_diagnostic.json` | First failed search before the rate-limit fix. This historical diagnostic is separate from the two completed reviews. |
| [RAG measurements](real_llm_results.json) · [review](example_summary.md) | Live search, notes, authenticated model responses, token use, timing and digest of the approved RAG review. |
| [Recommendation measurements](real_llm_recommendation_results.json) · [review](example_summary_recommendation.md) | The same fields for the cold-start review. |

## Reading a load run

1. `stream_sha256` hashes the generated workload serialized by Python's
   `json.dumps`. The ordered tuples hold planned offset, tenant, job class
   and key. See [the generators](../../../experiments/run_load.py).
2. `jobs_*.csv` records actual ISO 8601 creation, first start and completion
   times, tenant, class, outcome and idempotency key. A rejected request has
   no execution timestamps. Use `started_iso − created_iso` for initial wait.
   `planned_s` and `offered_s` measure planned and actual request dispatch
   relative to the monotonic start clock. Subtract them to reproduce
   `offer_delay_p95` in seconds. Use `answered_s − offered_s` for the latency
   of a logical submission, including the time spent on any retries.
   `http_attempts` counts its HTTP attempts. `admission_status` is the final
   HTTP status. `max_in_flight` limits concurrent requests from the generator.
   `work_s` sums timed Activity execution, `attempts` counts completed attempts
   and `publications` counts unique publication records for the job.
3. `snapshots_*.csv` samples seconds from run start, queued, running, waiting
   and active counts, running counts per tenant as JSON, cumulative decisions,
   completions and the oldest queue age in seconds. Approval continuations
   awaiting capacity count as queued. The sampler polls independently of
   submission. The chart plots every queue sample and averages running slots
   over two-second windows. Use the raw counts to check hard limits.
4. `processed_work_seconds_by_user` sums measured Activity execution time.
   The associated fractions are rounded to three decimal places. During-overload
   shares use `during_overload_work_seconds_by_user`, the cumulative timers
   at the last full-capacity sample with a backlog.
   Rounding can move the total slightly away from one.

## Reading an event run

`approval_receipt_latency` and `cancel_receipt_latency` match server receipt
timestamps to persisted transitions. The legacy field `event_to_terminal_latency`
holds client time to **exit approval waiting**. The client also records observed
cancellation and confirmation in SQLite. Samples and percentiles are rounded
independently to milliseconds. The first approval scenario contributes an
additional client observation.
