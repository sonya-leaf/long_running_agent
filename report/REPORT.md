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

| Scenario | Outcome | Total s | Started | Finished | Repeated step · attempts | Publications |
| --- | --- | --- | --- | --- | --- | --- |
| S0 Baseline | SUCCEEDED | 3.02 | 7 | 7 | — | 1 |
| S1 Transient failure | SUCCEEDED | 4.20 | 8 | 8 | publish ×2 | 1 |
| S2 Retry limit | FAILED | 1.56 | 3 | 3 | search ×2 | 0 |
| S3 Permanent error | FAILED | 1.01 | 3 | 3 | — | 0 |
| S4 Lost publication ACK | SUCCEEDED | 4.52 | 8 | 8 | publish ×2 | 1 |
| S5 Restart during approval | SUCCEEDED | 17.16 | 7 | 7 | — | 1 |
| S6 Restart during planning | SUCCEEDED | 29.49 | 8 | 7 | plan_search ×2 | 1 |
| S7 Step limit | FAILED | 1.45 | 3 | 3 | — | 0 |
| S8 Restart after planning | SUCCEEDED | 18.16 | 7 | 7 | — | 1 |
| S9 Changed worker settings | FAILED | 12.38 | 4 | 3 | plan_search ×2 | 0 |

Started counts physical attempts recorded before the call. Finished includes successful and failed returns. A worker kill can leave an attempt without a duration. S5 compared the SHA-256 digests of the draft before shutdown, the copy read during the outage and the published report. All three matched.

Recovery times in seconds. The S5 kill-to-ready interval includes the offline read. Only a live query counts as recovery.

| Run | Kill → ready | Ready → first step | Ready → waiting | Ready → terminal | Extra calls |
| --- | --- | --- | --- | --- | --- |
| S5 | 5.21 | 8.97 | 8.86 | 9.42 | 0 |
| S6 | 1.22 | 9.45 | 24.65 | 28.27 | 1 |
| S8 | 1.17 | 12.69 | 14.45 | 15.51 | 0 |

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
| E8 Decision and cancellation near deadline | TIMED_OUT | 0 |

| Observation | n | p50 s | p95 s | Max s |
| --- | --- | --- | --- | --- |
| Server · approval received → running | 30 | 0.091 | 0.209 | 0.266 |
| Server · cancel received → stopped | 30 | 0.484 | 0.605 | 0.62 |
| Client · approval → exit waiting | 31 | 0.146 | 0.222 | 0.268 |
| Client · cancel → stopped | 30 | 0.484 | 0.609 | 0.62 |
| Client · cancel → persisted terminal status | 30 | 0.487 | 0.617 | 0.645 |

Of 79 deliveries, 1 repeated an event ID, 3 arrived too late for a decision and 6 arrived after closure. The log shows **0 invalid transitions** and **0 terminal mutations**. The outbox had 0 pending deliveries.

### Scheduling under a burst

Each column averages three runs. Rejections, timeouts, HTTP retries and violations are totals.

| Metric | FIFO | Round robin |
| --- | --- | --- |
| Completed jobs | 200.00 | 200.00 |
| Wait p50, s | 27.24 | 26.16 |
| Wait p95, s | 66.03 | 77.39 |
| Longest wait, s | 70.34 | 82.35 |
| Jobs per second | 1.61 | 1.46 |
| Largest queue | 134.33 | 129.33 |
| Oldest queued job, s | 70.05 | 82.03 |
| Peak steady queue | 1.00 | 1.33 |
| Peak burst queue | 127.67 | 69.33 |
| Drain after burst, s | 72.68 | 85.80 |
| Rejections | 0 | 0 |
| Timeouts | 0 | 0 |
| HTTP retries | 4 | 9 |
| Cap violations | 0 | 0 |

Compared with FIFO, round robin changed the mean of the per-class p95 waits by **-43.5% for Bob and Carol** and **+21.7% for Alice**. Each class and seed has equal weight in these comparisons. Across all jobs, the mean run-level p95 changed by +17.2% and throughput by -9.5%.

![Queue length and running slots over time for seed 1](queue.svg)

The shaded band marks the planned burst. The top panel uses every sample. The lower panel averages slot counts in two-second windows and marks the final empty sample for each policy.

Offer lag measures how late the driver started each request relative to its scheduled time. POST latency runs from the first request to the admission response, including retries. The last three columns show each tenant’s share of timed Activity work.

| Seed | Policy | n | Offer lag p95 ms | POST p95 s | Wait p95 s | Max s | Jobs/s | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | fifo | 200 | 5.1 | 2.90 | 67.02 | 70.79 | 1.60 | 60.0% | 20.0% | 20.0% |
| 1 | fair | 200 | 5.1 | 1.78 | 77.07 | 83.07 | 1.46 | 60.0% | 20.1% | 19.9% |
| 2 | fifo | 200 | 5.1 | 1.22 | 64.71 | 69.56 | 1.63 | 60.0% | 20.0% | 20.0% |
| 2 | fair | 200 | 5.1 | 6.31 | 81.02 | 86.02 | 1.40 | 59.9% | 20.1% | 20.0% |
| 3 | fifo | 200 | 5.1 | 3.02 | 66.37 | 70.66 | 1.60 | 60.0% | 20.0% | 19.9% |
| 3 | fair | 200 | 5.1 | 3.53 | 74.06 | 77.95 | 1.51 | 60.0% | 20.0% | 20.0% |

The largest p95 offer lag was 0.005 s for round robin on seed 2. Paired runs share the same scheduled stream. Differences in actual dispatch and admission times also contribute to the observed waits.

Waiting time in seconds from creation to first execution. Counts sum the observations across seeds. Each time is the mean of three per-run statistics.

| Tenant | Class | FIFO n | p50 | p95 | Max | Fair n | p50 | p95 | Max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| alice | short | 180 | 21.26 | 66.57 | 69.95 | 180 | 42.82 | 79.88 | 82.12 |
| alice | long | 180 | 27.74 | 63.35 | 69.22 | 180 | 51.63 | 78.18 | 81.19 |
| bob | short | 60 | 33.75 | 65.11 | 66.12 | 60 | 17.06 | 37.40 | 38.63 |
| bob | long | 60 | 32.64 | 65.38 | 68.47 | 60 | 14.81 | 37.00 | 39.96 |
| carol | short | 60 | 21.11 | 62.69 | 66.95 | 60 | 12.64 | 34.93 | 36.78 |
| carol | long | 60 | 21.49 | 62.54 | 66.82 | 60 | 14.98 | 35.26 | 38.17 |

### Additional overload experiments

The single burst uses whole-run work shares. Flow experiments use cumulative shares at the last sample with full capacity and a backlog.

| Stream | Policy | n | Wait p95 s | Peak queue | HTTP retries | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Single burst | fifo | 120 | 94.74 | 109.0 | 0 | 33.2% | 33.6% | 33.2% |
| Single burst | fair | 120 | 96.38 | 110.0 | 2 | 33.2% | 33.3% | 33.5% |
| Balanced flow | fifo | 120 | 47.45 | 82.0 | 1 | 33.3% | 33.4% | 33.3% |
| Balanced flow | fair | 120 | 44.52 | 90.0 | 0 | 33.9% | 32.3% | 33.8% |
| Imbalanced flow | fifo | 120 | 53.51 | 92.0 | 2 | 51.4% | 25.2% | 23.4% |
| Imbalanced flow | fair | 120 | 62.14 | 92.0 | 0 | 35.6% | 34.9% | 29.5% |

On HTTP 500 or 503, the driver retried with the original creation key. Each accepted job has exactly one publication in the registry.

With the admission limit set to 4, the API returned **HTTP 429 for 32 of 40** requests. 8 succeeded and 0 expired.

### Live arXiv and DeepSeek

1. [How do researchers evaluate retrieval-augmented generation?](measurements/literature_summary/example_summary.md) — [per-call data](measurements/literature_summary/real_llm_results.json) · `deepseek-chat`
2. [Which approaches address cold start in recommender systems?](measurements/literature_summary/example_summary_recommendation.md) — [per-call data](measurements/literature_summary/real_llm_recommendation_results.json) · `deepseek-chat`

| Run | State | Publications | Papers | PDFs | Relevant | Calls | Input tokens | Output tokens | Model s | Total s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | SUCCEEDED | 1 | 3 | 3 | 3 | 3 | 33,418 | 1,219 | 10.65 | 21.65 |
| 2 | SUCCEEDED | 1 | 3 | 3 | 3 | 3 | 33,777 | 1,746 | 14.32 | 22.33 |

The two publications used **70,160 tokens** across 6 authenticated responses. PDFs count papers with extracted text. The model also sees the abstracts. Model time sums response latencies. Total time includes retrieval, workflow coordination, automated approval and observation of the terminal state.

<!-- AUTO-TABLES:END -->

## Interpretation

### Recovery and idempotency

S0 and S1 isolate the cost of a failed first publication attempt. S2 sets
the retry limit to two and injects five transient search failures. The
workflow stops after the second attempt and records the cause. S3 fails
immediately on a permanent error. S4 commits before simulating a lost
acknowledgment. Its retry reads the same row. The count of duplicate
**logical** side effects is zero.

S5 restarts while the draft is waiting. With the worker stopped, the
driver reads the saved status and draft from SQLite. The failed live query
adds up to four seconds to the kill-to-ready interval. The measurement of
resumption waits for the replacement worker to answer a live query. The
post-restart step time includes the driver's approval.

S8 tests automatic recovery. A five-second durable timer separates planning
from search. The driver kills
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
  The driver dispatches HTTP requests on a monotonic clock with up to 64
  simultaneous requests in flight. Approval and sampling run independently.
  The CSV records each scheduled time, actual offer, creation time, response
  time, HTTP attempts and response code. The API permits up to eight
  concurrent admission checks. Clients can therefore wait before the job
  is created. This time appears in POST latency. Initial queue wait starts
  at creation, and the intervals can overlap. The digest covers the ordered
  input, including tenant and class.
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
tenant. Its 120 jobs are scheduled for the same instant and sent in
bounded groups as HTTP capacity becomes available. Work is accumulated
Activity execution time, including simulated delays. It excludes approval waits. Shares at the last saturated sample are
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
