# Fieldnotes · Harness evaluation

**What survives a restart?** A committed planning result was reused after a
worker kill. Killing the worker during planning required one extra attempt.
The lost-acknowledgment experiment issued publication twice and produced a
single logical registration.

**Who benefits from fair scheduling?** Round robin reduced the p95 waits of
the two smaller tenants. The largest tenant waited longer. See the [paired
measurements](#scheduling-under-a-burst) for the effect on each job class
and overall throughput.

[Reproduction commands](../README.md#test-and-reproduce) · [Raw observations](measurements/literature_summary/) · [Validation code](../experiments/validate_results.py)

## Environment and method

Measurements were taken locally on macOS 27.2.1, Apple Silicon, Python
3.13.5, Temporal CLI 1.10.1 with dev server 1.32.2, Temporal Python SDK
1.36.1 and FastAPI 0.165.0. API and worker were separate processes sharing
a SQLite registry on local disk. Each run had a fresh task queue, scheduler
and registry. The Docker configuration was checked statically. All timings
below come from native processes. Some suites ran concurrently on separate
local task queues. They shared the host's CPU and disk.

The agent plans search queries, retrieves documents, judges evidence, chooses
whether to refine the search, builds an outline and drafts a review. Approval
precedes saving and publication. A normal one-pass job has seven logical
Activities excluding status projection. Each experiment drives the real API,
Temporal, registry and publication receiver. Simulations substitute deterministic
tools and model responses. The live results have a separate section.

## Measurements

`make report-gen` reads the JSON and CSV observations. `make exp-validate`
recomputes distributions and checks generated content. Times are seconds.
A percentile uses linear interpolation at rank `(n − 1) × p` on sorted values.

<!-- AUTO-TABLES:START -->

### Recovery and idempotency

| Scenario | Outcome | Total s | Repeated step · attempts | Publications |
| --- | --- | --- | --- | --- |
| S0 Baseline | SUCCEEDED | 3.51 | — | 1 |
| S1 Transient failure | SUCCEEDED | 4.74 | publish ×2 | 1 |
| S2 Retry limit | FAILED | 1.86 | search ×2 | 0 |
| S3 Permanent error | FAILED | 1.39 | — | 0 |
| S4 Lost publication ACK | SUCCEEDED | 5.09 | publish ×2 | 1 |
| S5 Restart during approval | SUCCEEDED | 13.57 | — | 1 |
| S6 Restart during planning | SUCCEEDED | 29.90 | plan_search ×2 | 1 |
| S7 Step limit | FAILED | 2.30 | — | 0 |
| S8 Restart after planning | SUCCEEDED | 18.77 | — | 1 |
| S9 Changed worker settings | FAILED | 12.52 | search ×2 | 0 |

Recovery times in seconds, measured from the restored worker’s readiness marker.

| Run | Kill → ready | Ready → first step | Ready → waiting | Ready → terminal | Extra calls |
| --- | --- | --- | --- | --- | --- |
| S5 | 1.52 | 8.93 | 8.62 | 9.82 | 0 |
| S6 | 1.43 | 9.2 | 24.56 | 28.24 | 1 |
| S8 | 2.4 | 11.57 | 13.75 | 14.87 | 0 |

### External events

| Scenario | Outcome | Publications |
| --- | --- | --- |
| E1 On-time approval | SUCCEEDED | 1 |
| E2 No response | TIMED_OUT | 0 |
| E3 Duplicate approval | SUCCEEDED | 1 |
| E4 Approval after cancellation | CANCELLED | 0 |
| E5 Approval and cancellation at publication | SUCCEEDED | 1 |
| E6 Worker restart while waiting | SUCCEEDED | 1 |
| E7 Deadline during publication | SUCCEEDED | 1 |
| E8 Decision and cancellation near deadline | CANCELLED | 0 |

| Observation | n | p50 s | p95 s | Max s |
| --- | --- | --- | --- | --- |
| Server · approval received → running | 30 | 0.067 | 0.171 | 0.196 |
| Server · cancel received → stopped | 30 | 0.078 | 0.513 | 0.518 |
| Client · approval → exit waiting | 31 | 0.127 | 0.189 | 0.197 |
| Client · cancel → stopped | 30 | 0.135 | 0.514 | 0.522 |
| Client · cancel → persisted terminal status | 30 | 0.137 | 0.516 | 0.574 |

Of 79 deliveries, 1 repeated an event ID, 3 arrived too late for a decision and 5 arrived after closure. The log shows **0 invalid transitions** and **0 terminal mutations**. The outbox had 0 pending deliveries.

### Scheduling under a burst

Each column averages three runs. Rejections, timeouts and violations are totals.

| Metric | FIFO | Round robin |
| --- | --- | --- |
| Completed jobs | 200.00 | 200.00 |
| Wait p50, s | 25.22 | 23.56 |
| Wait p95, s | 62.32 | 70.76 |
| Longest wait, s | 66.16 | 75.26 |
| Jobs per second | 1.67 | 1.55 |
| Largest queue | 130.67 | 133.33 |
| Oldest queued job, s | 65.78 | 74.87 |
| Peak steady queue | 1.00 | 1.00 |
| Peak burst queue | 65.33 | 111.33 |
| Drain after burst, s | 68.36 | 77.78 |
| Rejections | 0 | 0 |
| Timeouts | 0 | 0 |
| Cap violations | 0 | 0 |

Compared with FIFO, round robin changed the mean of the per-class p95 waits by **-45.9% for Bob and Carol** and **+18.2% for Alice**. Each class and seed has equal weight in these comparisons. Across all jobs, the mean run-level p95 changed by +13.5% and throughput by -7.3%.

![Queue length and running slots over time for seed 1](queue.svg)

The shaded band marks the planned burst. The top panel uses every sample. The lower panel averages slot counts in two-second windows and marks the final empty sample for each policy.

Offer lag measures how late the driver started each request relative to its scheduled time. The last three columns show each tenant’s share of timed Activity work.

| Seed | Policy | n | Offer lag p95 ms | Wait p95 s | Max s | Jobs/s | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | fifo | 200 | 9.9 | 64.46 | 67.87 | 1.64 | 60.0% | 20.0% | 20.0% |
| 1 | fair | 200 | 1452.6 | 71.55 | 76.36 | 1.52 | 60.0% | 20.0% | 20.0% |
| 2 | fifo | 200 | 8.6 | 61.78 | 65.96 | 1.68 | 60.0% | 20.0% | 20.0% |
| 2 | fair | 200 | 10.1 | 71.75 | 76.51 | 1.55 | 59.9% | 20.0% | 20.0% |
| 3 | fifo | 200 | 9.9 | 60.70 | 64.65 | 1.68 | 60.0% | 20.0% | 20.0% |
| 3 | fair | 200 | 10.1 | 68.98 | 72.90 | 1.58 | 60.0% | 20.0% | 20.0% |

The largest p95 offer lag was 1.453 s for round robin on seed 1. Paired runs share the same scheduled stream. Differences in actual dispatch and admission times also contribute to the observed waits.

Waiting time in seconds from creation to first execution. Counts sum the observations across seeds. Each time is the mean of three per-run statistics.

| Tenant | Class | FIFO n | p50 | p95 | Max | Fair n | p50 | p95 | Max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| alice | short | 180 | 19.32 | 62.61 | 65.92 | 180 | 38.97 | 72.76 | 75.17 |
| alice | long | 180 | 25.71 | 59.36 | 65.49 | 180 | 46.25 | 71.44 | 74.35 |
| bob | short | 60 | 32.47 | 61.13 | 62.11 | 60 | 15.30 | 32.64 | 34.12 |
| bob | long | 60 | 31.28 | 61.31 | 64.77 | 60 | 13.39 | 33.43 | 35.00 |
| carol | short | 60 | 20.01 | 58.72 | 63.05 | 60 | 11.66 | 31.65 | 33.00 |
| carol | long | 60 | 20.82 | 58.61 | 62.68 | 60 | 13.96 | 31.96 | 33.79 |

### Additional overload experiments

The single burst uses whole-run work shares. Flow experiments use cumulative shares at the last sample with full capacity and a backlog.

| Stream | Policy | n | Wait p95 s | Peak queue | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Single burst | fifo | 120 | 92.36 | 112.0 | 33.3% | 33.3% | 33.3% |
| Single burst | fair | 120 | 96.49 | 109.0 | 33.3% | 33.3% | 33.4% |
| Balanced flow | fifo | 120 | 43.29 | 92.0 | 33.3% | 33.3% | 33.3% |
| Balanced flow | fair | 120 | 42.96 | 92.0 | 33.8% | 32.6% | 33.6% |
| Imbalanced flow | fifo | 120 | 50.75 | 92.0 | 52.2% | 24.7% | 23.0% |
| Imbalanced flow | fair | 120 | 57.64 | 86.0 | 34.3% | 34.3% | 31.4% |

With the admission limit set to 4, the API returned **HTTP 429 for 31 of 40** requests. 9 succeeded and 0 expired.

### Live arXiv and DeepSeek

1. [How do researchers evaluate retrieval-augmented generation?](measurements/literature_summary/example_summary.md) — [per-call data](measurements/literature_summary/real_llm_results.json) · `deepseek-chat`
2. [Which approaches address cold start in recommender systems?](measurements/literature_summary/example_summary_recommendation.md) — [per-call data](measurements/literature_summary/real_llm_recommendation_results.json) · `deepseek-chat`

| Run | State | Publications | Papers | PDFs | Relevant | Calls | Input tokens | Output tokens | Model s | Total s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | SUCCEEDED | 1 | 3 | 3 | 3 | 3 | 30,332 | 1,538 | 10.26 | 17.24 |
| 2 | SUCCEEDED | 1 | 3 | 3 | 3 | 3 | 32,656 | 1,615 | 9.91 | 17.17 |

The two publications used **66,141 tokens** across 6 authenticated responses. PDFs count papers with extracted text. The model also sees the abstracts. Model time sums response latencies. Total time includes retrieval, workflow coordination, automated approval and observation of the terminal state.

<!-- AUTO-TABLES:END -->

## Interpretation

### Recovery and idempotency

S0 and S1 isolate the cost of a failed first publication attempt. S2 sets
the retry limit to two and injects five transient search failures. The
workflow stops after the second attempt and records the cause. S3 fails
immediately on a permanent error. S4 commits before simulating a lost
acknowledgment. Its retry reads the same row. The count of duplicate
**logical** side effects is zero.

S5 restarts while the draft is waiting. The post-restart step time includes
the driver's approval. S8 is the stronger test of automatic recovery. A
five-second durable timer separates planning from search. The driver kills
the worker during this pause. Search is the first step on the replacement
worker, before any approval or other external signal. The planning attempt
sequence stays at `[1]`.

S6 kills the worker during a simulated three-second model call. The replacement
waits for the original attempt to time out and for retry backoff. The
experiment sets a ten-second per-attempt timeout. With a remote provider,
the first request could have completed and incurred a charge despite the
missing result. The simulator used no tokens. The extra call is the measured
recovery cost. S7 checks the step cap and S9 shows that changing a worker's
environment during recovery leaves the creation-time cap in force.

Job duration uses creation and terminal timestamps. Worker readiness is
recorded just before polling begins. The first-step measurement uses the
first correlated Activity start after that marker. It includes task delivery
and replay. Kill-to-ready measures process replacement. Ready-to-terminal
includes driver observation latency. These are individual fault injections,
so they establish behavior and illustrate costs without estimating a tail
distribution for recovery.

### External events and races

The approval and cancellation samples use independent jobs. Server latency
runs from the HTTP handler's recorded receipt to the worker log immediately
after the corresponding SQLite transition. The client also times submission
through its first successful observation, including HTTP confirmation and
polling. The client checks the registry separately for terminal persistence.
An observed stop means `CANCELLED` at a safe boundary. Outstanding external
requests may have already executed. Most approval samples use a short
simulated delay of 50 ms, while cancellation interrupts running jobs with
400 ms steps.

E3 sends one event ID twice and then a distinct approval. The first valid
decision is final. Delivery attempts and deduplicated outcomes describe the
same repeat from two perspectives and must be counted separately. E4 tests
a late approval against an already cancelled job. E6 verifies both the exact
deadline and the pending approval ID after a restart.

E5 releases a blocked publication, a second approval request and cancellation
from one barrier. E7 holds publication open across the deadline. In both
cases successful publication is final. E8 submits the **first** decision and
a cancellation near the deadline while the job is waiting. Cancellation or
timeout can win before publication. Each race must record one terminal
transition, with no subsequent mutation. No distribution of race outcomes
is inferred from these trials.

### Load design and interpretation

Each policy receives the same planned stream for seeds 1, 2 and 3. Jobs are
shuffled within a fixed composition. Alice submits 120 and Bob and Carol
submit 40 each, split evenly between short and long. Each job has one
research pass and automated approval. Timed steps use 30 ms or 250 ms.
Both policies have four slots, a per-tenant cap of three, and admission
capacity of 400. FIFO runs first for seeds 1 and 3. Round robin runs
first for seed 2.

- **Steady load** schedules one arrival per second through 40 s, below
  measured throughput. The queue stays small.
- **Burst** schedules 160 more arrivals at 80 ms intervals through 52.8 s.
  The driver dispatches HTTP requests on a monotonic clock with up to 16
  simultaneous admissions in flight. Approval and sampling run independently.
  The CSV records each scheduled time, actual offer, creation and response
  code. The digest covers the ordered input, including tenant and class.
  Network and scheduling delays can still affect arrival order.
- **Recovery** stops submissions and waits for four successive empty samples
  with every job terminal. Drain time starts at the planned end of the burst.

Waiting time measures creation to the **first** start. The oldest queued age
is sampled from the scheduler, which also includes approved continuations
waiting for capacity. Both are useful because approval can introduce another
queueing delay. Throughput divides completed jobs by the interval from first
creation to last completion. The snapshot files contain running, waiting,
queued and active totals over time. Samples can miss short spikes. The
scheduler itself enforces limits before dispatch.

Round robin chooses one eligible tenant at a time in cyclic order. Among jobs
of the same tenant the oldest eligible entry wins. FIFO selects the oldest
eligible entry globally. Both skip tenants at their cap. There is one priority.
Segments are nonpreemptive. A short job can sit behind a long job even when
its tenant is next. As the smaller backlogs drain, the remaining tenant
can use only three of four slots. That idle slot can extend the drain even while
smaller tenants get earlier service.

Whole-run work shares converge toward the input mix once every job finishes.
For a view during saturation, the supplemental flows schedule 120 jobs
at 100 ms intervals with four global slots and two per tenant. The imbalanced
flow uses a 60/20/20 split. The single burst uses two slots and one per
tenant. Work is accumulated Activity execution time, including simulated
delays. It excludes approval waits. Shares at the last saturated sample are
cumulative and depend on job durations. Equal turns cannot guarantee equal
CPU time. All tenants made progress in these finite runs. Continued excess
demand eventually exhausts the admission budget and new requests receive
HTTP 429. Per-tenant scheduling alone cannot reserve admission capacity.

Three seeds and small per-group tails limit precision. The dev server,
polling and other concurrent checks affect absolute timings.
Treat the comparison as an observation of this workload.

### Live-model boundaries

An [earlier diagnostic run](measurements/literature_summary/live_search_diagnostic.json)
spent 98 tokens on planning, then failed on an arXiv timeout and a subsequent
HTTP 429. It published nothing. The original search discarded successful
results if a later query failed. The revised planner asks for a single focused
initial query. The tool spaces requests, waits longer after throttling and
preserves partial evidence with an explicit warning when a later query has
a transient failure. The two successful runs above were recorded after the
fix. The diagnostic tokens are excluded from their totals.

The live runner uses public arXiv material and an authenticated DeepSeek
endpoint. It limits each search to three records and allows one follow-up.
A PDF can fall back to its abstract. A reviewer's relevance judgment and
the model's claims still require human scrutiny. The experiment automates
approval to exercise the publication path. It checks the approved text,
saved file and downloaded publication for equality and records the SHA-256
digest. Token counts are provider-reported per successful response. A
billed amount was unavailable. Failed connections and requests without
a usable response cannot be priced from these records.

## Six design answers

| Question | Answer |
| --- | --- |
| Where is job state stored? | Temporal history owns progress, timers and completed results. SQLite stores HTTP identities, delivery attempts, projections, work counters and publications. The filesystem holds Markdown copies. |
| What if a process dies between updating state and emitting the next event? | Temporal replays the last committed history and reschedules unfinished work. The API commits each pending event before signaling it. A relay resumes after restart. Creation also records a pending submission in the same transaction. The API resumes it under its original ID, even without a client retry. |
| What may repeat? | A physical Activity, HTTP call or Signal may repeat. Timeouts and capped retries bound work. Event IDs protect decisions. A unique publication ID protects the logical registration. |
| How are races settled? | History orders events. At a normal boundary cancellation precedes expiry. A successful publication already in progress wins. Terminal states stay fixed. |
| What ensures fairness under pressure? | Round robin across eligible tenants, oldest first within each, plus global and tenant caps. Approval frees a slot. The admission limit rejects excess work. |
| Which layer provides each guarantee? | Temporal supplies history, replay, retries, timers, Signals and task delivery. Application code supplies budgets, deduplication, the SQLite outbox, race rules, admission and fair dispatch. |
