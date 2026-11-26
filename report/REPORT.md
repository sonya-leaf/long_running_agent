# arXiv related-work summary: execution harness evaluation

## Environment and scenario

macOS on Apple Silicon; Python 3.13.5; Temporal dev server 1.32.2 / CLI 1.10.1;
Temporal Python SDK 1.36.1; FastAPI 0.165.0. Dependencies are pinned in requirements.txt.
All simulated experiments use deterministic LLM/search adapters. The real-model
run uses DeepSeek deepseek-chat and live arXiv retrieval, with separate token and
latency records. Raw data is in measurements/literature_summary/.

Jobs plan queries for the user request, retrieve papers, review relevance and
coverage, optionally search again, build a summary outline and write the summary.
Human approval precedes saving and idempotent publication. A bounded search may
finish with an explicit limited-evidence summary. Five computational Activities
precede approval in a single search pass; saving and publication follow it.

## Measurements

The following tables are generated from raw JSON by make report-gen. Sample counts
accompany percentiles; simulated and real-model measurements are separate.

<!-- AUTO-TABLES:START -->
### Recovery, retries, idempotency

| Scenario | Final | Pubs |
| --- | --- | --- |
| S0 baseline | SUCCEEDED | 1 |
| S1 transient→success | SUCCEEDED | 1 |
| S2 transient exhausted | FAILED | — |
| S3 permanent | FAILED | — |
| S4 lost ack | SUCCEEDED | 1 |
| S5 restart between steps | SUCCEEDED | 1 |
| S6 restart during call | SUCCEEDED | 1 |
| S7 MAX_STEPS | FAILED | — |
| S8 restart between activities | SUCCEEDED | 1 |
| S9 config snapshot replay | FAILED | — |

Recovery summary (physical LLM/tool calls vs logical steps):

| Scenario | Physical | Logical | Extra (re-runs) |
| --- | --- | --- | --- |
| S5 | 7 | 7 | 0 |
| S6 | 6 | 5 | 1 |
| S8 | 5 | 5 | 0 |

Recovery timing (s), split from the restored-worker-ready instant:

| Scenario | kill→ready | ready→first activity | ready→WAITING | ready→complete |
| --- | --- | --- | --- | --- |
| S5 | 0.98 | 11.71 | 11.58 | 12.16 |
| S6 | 0.99 | 58.59 | 73.97 | 77.67 |
| S8 | 1.17 | 12.78 | 14.53 | 15.17 |

### Event-driven lifecycle

| Scenario | Final state | Publications |
| --- | --- | --- |
| E1 approval on time | SUCCEEDED | 1 |
| E2 no approval | TIMED_OUT | — |
| E3 duplicate event | SUCCEEDED | 1 |
| E4 approval after cancel | CANCELLED | 0 |
| E5 approval+cancel race | CANCELLED | 0 |
| E6 restart while waiting | SUCCEEDED | — |
| E7 race with barrier | SUCCEEDED | 1 |
| E8 literal 3-way race | CANCELLED | 0 |

Latencies (metrics.pct, n/max reported):

| metric | p50 (s) | p95 (s) | n | max (s) |
| --- | --- | --- | --- | --- |
| event_to_transition | 0.087 | 0.126 | 31 | 0.132 |
| cancel_to_stop | 0.126 | 0.302 | 30 | 0.325 |
| cancel_to_terminal | 0.168 | 0.339 | 30 | 0.368 |

Event-classification counters (terminal_events = deliveries after a
terminal state; terminal_mutations = actual re-mutations, must be 0;
redeliveries = delivery-log redeliveries; deduplicated_events = workflow
dedup outcomes — each is counted once, never summed):

| duplicate | deduplicated_events | redeliveries | late | invalid | terminal_events | terminal_mutations | total |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 1 | 1 | 2 | 0 | 5 | 0 | 78 |

### Load (mean over 3 seeds, alice submits 3x bob/carol)

| Metric | FIFO | Fair |
| --- | --- | --- |
| Completed / run | 200.00 | 200.00 |
| Waiting p50 (s) | 8.07 | 5.95 |
| Waiting p95 (s) | 33.01 | 35.41 |
| Waiting max (s) | 35.15 | 37.80 |
| Throughput (jobs/s) | 2.54 | 2.51 |
| Max queue length (observed) | 85.7 | 86.7 |
| Max oldest-queued age (s) | 34.8 | 37.3 |
| Scheduler rollover_count | 3 | 4 |
| Rejected (HTTP 429) / expired | 0 / 0 | — |
| Concurrency violations | 0 | 0 |
| **Processed-work share** alice / bob / carol | 0.600/0.200/0.200 | 0.600/0.200/0.200 |
| **Steady max queue** (below capacity) | 1.00 | 1.00 |
| **Burst max queue** (above capacity) | 85.67 | 86.67 |
| Queue grew in burst (all seeds) | True | True |
| Recovery drained to 0 (all seeds) | True | True |

Per-group waiting time (n and p95, separated by policy):

| group | FIFO n | FIFO p95 (s) | FIFO max (s) | Fair n | Fair p95 (s) | Fair max (s) |
| --- | --- | --- | --- | --- | --- | --- |
| alice:short | 180 | 34.05 | 35.15 | 180 | 36.60 | 37.80 |
| alice:long | 180 | 33.29 | 34.61 | 180 | 35.69 | 37.06 |
| bob:short | 60 | 13.15 | 14.40 | 60 | 7.55 | 7.93 |
| bob:long | 60 | 13.64 | 14.47 | 60 | 7.99 | 9.00 |
| carol:short | 60 | 10.01 | 11.40 | 60 | 5.59 | 6.10 |
| carol:long | 60 | 9.85 | 11.23 | 60 | 6.34 | 6.60 |

### Backlog-contention (same 120-job burst, both policies)

| Metric | FIFO | Fair |
| --- | --- | --- |
| Completed | 120 | 120 |
| Max queue length | 112.0 | 110.0 |
| Max oldest-queued age (s) | 97.6 | 95.8 |
| Waiting p95 (s) | 91.9 | 91.5 |
| all_users_completed | True | True |
| Concurrency violations | 0 | 0 |
| Processed-work share alice/bob/carol | 0.333/0.333/0.334 | 0.333/0.333/0.334 |

### Sustained-overload (continuous 3-user flow, both policies, same seed)

| Metric | FIFO | Fair |
| --- | --- | --- |
| Completed / submitted | 120 | 120 |
| Waiting p50 (s) | 21.40 | 20.32 |
| Waiting p95 (s) | 41.79 | 41.21 |
| Max queue length | 90.0 | 90.0 |
| Max oldest-queued age (s) | 43.9 | 43.0 |
| Rejected (HTTP 429) / expired | 0 / 0 | 0 / 0 |
| all_users_completed (no starvation) | True | True |
| Processed-work share alice/bob/carol | 0.334/0.333/0.334 | 0.333/0.334/0.333 |

### Imbalanced sustained-overload fairness (alice ~3x bob/carol, both policies, same seed)

Work share per user measured DURING sustained overload (before full drain):

| user | FIFO share | Fair share |
| --- | --- | --- |
| alice | 0.517 | 0.346 |
| bob | 0.252 | 0.341 |
| carol | 0.232 | 0.313 |

| Metric | FIFO | Fair |
| --- | --- | --- |
| Completed / submitted | 120 | 120 |
| Max queue length | 93.0 | 91.0 |
| Max oldest-queued age (s) | 56.8 | 63.8 |
| all_users_completed (no starvation) | True | True |
| Others got resources (bob/carol non-zero) | True | True |

### Queue-limit rejection (QUEUE_LIMIT=4)

Submitted 40, **32 rejected (HTTP 429)**, 8 admitted (8 succeeded, 0 expired).

### Real LLM run (DeepSeek)

- Provider: **deepseek** · Model: **deepseek-chat** · State: **SUCCEEDED**
- Authenticated requests: **3** (every per-call record `authenticated=true`)
- Tokens: prompt 46129 + completion 1950 = **48079**
- Latency (sum of calls): **17.689 s**
- Cost: not computed: the DeepSeek API response carries no cost metadata and pricing is tier/region dependent; per-call prompt/completion tokens are recorded so cost can be derived given a known rate
- Mock-difference (output ≠ deterministic mock template): **True**
- Publication: `job-a98353dc29bb` · [Complete summary](measurements/literature_summary/example_summary.md)

<!-- AUTO-TABLES:END -->

## Recovery and event lifecycle

S0 measures a no-failure baseline. S1/S2 distinguish recovered and exhausted
transient failures; S3 tests a permanent error without retries. S4 commits the
publication before losing its acknowledgment. The unique publication key prevents
duplicate logical publication on retry. S5 restarts while waiting between steps;
S6 interrupts an active call. S8 kills the worker after plan_search completes and
before search is scheduled, using a durable boundary timer: automatic continuation
and attempt counts establish that completed work was not rerun. S7 exercises a
three-step budget; S9 changes worker configuration on restart and verifies the
creation-time budget remains authoritative.

Recovery latency is measured from a worker-ready marker to the first resumed
Activity, separately from process startup and final completion. An interrupted
call can wait for its Activity timeout and retry backoff. For S5 and S6 the job
was already at WAITING_EVENT when the worker restarted, so the "first resumed
Activity" is the work that follows an external approval; awaiting approval is
observable independently of resuming an Activity, which is why ready→WAITING
(11.58 s) can be recorded before ready→first activity (11.71 s). S8 measures the
cleaner case — a restart between two scheduled Activities — so its ready→first
activity is the authoritative restart cost. Physical LLM/tool calls can repeat;
the reported extra calls quantify that consequence. Simulators have no token
charge. No single physical LLM-call guarantee is claimed.

E1–E6 test on-time approval, missing approval, duplicate delivery, late approval
after cancellation, races and restart during waiting. E7 releases approval and
cancellation while publication is already in flight, with deadline expiry before
completion. Its deadline measurement is a timestamp comparison. The experiment
tests the documented publication boundary and terminal immutability. E8 is the
literal three-way race the earlier scenarios only approximate: while the job is
still genuinely awaiting approval (WAITING_EVENT, no decision made yet), an
approval, a cancellation and the deadline are released from a single barrier, so
the winner is not predetermined. The primary approval genuinely competes
(recorded outcome approved) against the cancellation, which won via the
race-resolution rule; the job reached exactly one terminal state, the losing
event was ignored, and the terminal state did not mutate. E8 therefore exercises
the same invariants as E7 (single terminal transition, immutability) from the
decision point, not after it. Event and cancellation latencies are measured over
30 jobs per metric (31 for the approval-to-transition metric, which includes E1),
so the p50/p95 come from a meaningful sample rather than a handful of observations.
The figures still include client request/polling overhead and reflect a local dev
server, so they are comparable against the other local measurements rather than a
production tail-latency estimate. Cancellation latency measures a safe boundary,
not immediate abortion of an external operation.

## Load design and interpretation

All six main runs completed all 200 jobs with zero concurrency violations and
drained their queues after the burst. Fair scheduling reduced overall median
waiting from 8.07 to 5.95 seconds and improved bob/carol's tails, while increasing
alice's tail and overall p95 from 33.01 to 35.41 seconds. Throughput was similar:
2.54 versus 2.51 jobs/second. This is a user-isolation trade-off, not a universal
latency improvement. During imbalanced saturation, alice's measured work share
was 0.517 under FIFO and 0.346 under fair, with correspondingly larger shares for
the other users. The rejection experiment refused 32 of 40 submissions and
completed all eight admitted jobs. Recovery and event runs produced no duplicate
logical publications or terminal-state mutations.

The main comparison uses 200 jobs per run: alice submits 120, bob and carol 40 each,
split equally between short and long classes. Each user/class has at least 20
observations per run. Seeds 1, 2 and 3 define identical incoming streams for FIFO
and fair. Forty steady arrivals precede a 160-job burst and recovery. The shared
resource limits are 12 global slots and four per tenant, with admission limit 400.
Snapshot CSVs capture queue length, active execution and oldest queued age.

Per-tenant limits isolate the heavy submitter under both policies. Round-robin
changes which eligible tenant receives the next free slot; it need not improve
overall p95 or throughput. Long nonpreemptive execution segments still delay short
jobs. A separate 120-job contention run uses two slots and one per tenant.
Sustained-load runs measure progress under continued arrivals; the imbalanced
variant compares work shares during saturation, before the backlog drains.

Processed-work share sums Activity execution seconds per tenant; completed-job
share is a distinct metric. After all accepted work drains, work share reflects
the submitted mix, so it alone does not prove fairness. During-overload shares,
per-group waiting distributions and continued tenant progress provide the more
useful comparison. Finite experiments show no observed starvation, not a bound
for arbitrary infinite workloads. The separate small-admission-limit test measures
observable HTTP 429 rejection rather than hiding rejected work from the load study.

## Persistence, races and responsibility boundaries

Temporal history stores authoritative job progress, completed Activity results,
timers and signals. SQLite stores creation keys, the status projection, publication
keys and the delivery outbox. A workflow-task restart replays history and resumes
the next step; a failure after event registration is recovered by outbox relay.
Creation interrupted before submission requires an idempotent client retry.

Application code implements publication deduplication, event identity/conflict
checks, approval correlation, cancellation boundaries, admission and scheduling.
Temporal provides durable orchestration, retries, timers and replay. Physical
signal delivery is at-least-once; repeated logical actions are guarded by IDs and
state. At boundaries cancellation precedes deadline expiry. Publication already
in flight can commit and succeed after either event; terminal state is immutable.

A premature approval (submitted while the job was not yet awaiting approval) is
stamped at submission from the workflow's authoritative state and persisted with
the delivery. The workflow rejects it as `late_approval` even if an outbox relay
delivers it after the job reached `WAITING_EVENT` — a premature approval never
becomes a valid approval across a crash/recovery.

Waiting for approval holds an admission place but releases execution capacity.
Approved jobs reacquire a slot. Fair scheduling rotates tenants over new and
resumed work, with oldest-first order within each tenant. Admission bounds total
nonterminal work and rejects overflow. Continue-as-new preserves active state and
completed results while limiting workflow-history growth.

## Verification and limits

The automated suite includes 36 unit/literature tests and 57 integration tests covering
idempotency, terminal states, cancellation, concurrency, outbox recovery and
rollovers. Integration teardown checks zero remaining workflows on its test queue.
make report reproduces all simulated experiments; make exp-real-llm separately
reproduces the authenticated model run. make exp-validate checks measurement
completeness, invariants and generated-table consistency.

The real run's complete output is measurements/literature_summary/example_summary.md.
It is a single functional demonstration, not a model throughput study. Its recorded
tokens permit cost calculation with an applicable price; no monetary price is
assumed. Search is bounded, source PDFs can be unavailable, and human approval
remains necessary for model-generated factual summaries. The local SQLite/filesystem
setup demonstrates worker recovery, not resilience to loss of the host or storage.
