# Fieldnotes reliability and scheduling

22–24 December 2026 (Moscow, UTC+3) · [Run instructions](../README.md#test-and-reproduce) · [Measurements and definitions](measurements/literature_summary/README.md) · [Table and chart generator](../experiments/report_gen.py)

## Environment and method

| Layer | Configuration |
| --- | --- |
| Host | Windows, Docker Desktop, Linux amd64 containers, 8 logical CPUs and 7.61 GiB available to Docker |
| Runtime | Docker Engine 26.1.1, Compose 2.27.0, Python 3.13.5, Debian Bookworm |
| Application | FastAPI 0.165.0, SQLite in WAL mode |
| Temporal | CLI 1.10.1, dev server 1.32.2, Python SDK 1.36.1 |
| Build | [Dockerfile](../Dockerfile), [Compose services](../docker-compose.yml), [pinned packages](../requirements.txt) |

The recovery measurements date from 23–24 December. The other results
come from the 22 December run with empty volumes. The runner isolates
each suite with its own API and worker processes, SQLite registry and Temporal
task queue. Each load run uses a fresh scheduler. The in-memory `test-temporal`
server stays up during worker restarts. These trials cover worker loss only.

Only the [live review](#live-review-analysis) uses arXiv and a real LLM (DeepSeek).
The other experiments use deterministic search and model adapters with
the same API, workflows and publication receiver. A single pass has seven
agent Activities, excluding status writes. The client automates all approvals.

The [140 unit tests](../tests/unit/) cover scheduling, retries, delivery
and metrics. All 65 integration tests pass in this run. [Teardown](measurements/literature_summary/integration_cleanup.json)
confirms that no workflows remain active on the suite's queue.

Timestamps in the data use UTC. Times are in seconds unless labeled
otherwise. Percentiles use linear interpolation between adjacent sorted
observations. Calculations use unrounded values where available.

## Recovery and idempotency

The [fault driver](../experiments/run_failures.py) checks that Temporal and
SQLite agree on the terminal state. Total time runs from job creation to
the persisted terminal transition. Starts count physical attempts. Finishes
include successful and failed returns. A killed attempt can lack a finish.

### How does the interruption point affect recovery?

Each of four [blocks](measurements/literature_summary/controls_results.json)
contains one uninterrupted job and three jobs with one worker kill each.
The order rotates so each case occupies each position once. Jobs run serially,
each with a fresh queue and registry.

All 16 jobs use the same request, one search round, a 3 s delay on each of
six timed steps and a 5 s Temporal timer after planning. Each attempt has
a 10 s timeout. The policy allows three attempts with 1 s and 2 s backoffs.
The driver waits 0.5 s after detecting the target phase, kills the worker,
reads the local snapshot and starts a replacement. It approves automatically
once a live query and the registry confirm the wait and the slot is free.

For each restart, we subtract the uninterrupted job time in the same block,
then take the median of those four differences. Counts are totals across
four jobs per row. Recovery latency runs from the replacement worker's
readiness signal just before polling to the first logged agent Activity.

<!-- AUTO-TABLES:recovery:START -->

| Interruption | Median total (s) | Median paired Δ (s) | Starts | Finishes | Retries | Publications |
| --- | --- | --- | --- | --- | --- | --- |
| S0 No crash | 23.58 | — | 28 | 28 | 0 | 4 |
| S6 During planning | 34.67 | +11.08 | 32 | 28 | 4 | 4 |
| S8 After planning | 33.65 | +10.05 | 28 | 28 | 0 | 4 |
| S5 Awaiting approval | 34.77 | +11.20 | 28 | 28 | 0 | 4 |

Restart intervals in seconds. Each column gives the median except the range, which shows the shortest and longest observed latencies.

| Run | Kill → ready | Ready → first step | First-step range | Ready → observed wait | Ready → terminal |
| --- | --- | --- | --- | --- | --- |
| S6 | 2.58 | 7.89 | 7.57–8.24 | 28.23 | 31.34 |
| S8 | 2.13 | 12.45 | 12.27–12.53 | 24.77 | 27.91 |
| S5 | 2.30 | 8.52 | 8.49–8.61 | 8.44 | 11.57 |

<!-- AUTO-TABLES:recovery:END -->

### What delays recovery?

- **S6, during planning.** The first attempt starts but never records a
  result. Temporal waits for the timeout and retry delay. Planning starts
  twice in each run. Every subsequent step starts once.
- **S8, after planning.** The replacement reuses the plan. Search starts
  without an external signal. The 12.45 s median is the longest delay to
  the next step despite zero retries. The 5 s timer accounts for only part
  of it. The logs do not separate scheduling, polling and replay time.
- **S5, awaiting approval.** The worker restores the same approval ID. The
  first new step, `save_report`, follows automatic approval. The interval
  includes the driver's checks, approval delivery and slot acquisition.
  In every run the SQLite draft read during the outage, the draft read
  after restart and the published report have identical SHA-256 digests.

All 16 jobs produce the same review and register it once per job. Only interrupted planning
adds a call. The mock provider consumes no paid tokens. A live provider
can finish a request even when its response is lost and charge for both
attempts. Four observations per case describe these runs only. They do
not establish a tail latency or isolate the cost of replay.

### Retry and budget checks

Each [fault case](measurements/literature_summary/failures_results.json)
uses one short job to test a specific failure policy.

<!-- AUTO-TABLES:faults:START -->

| Scenario | Outcome | Total (s) | Starts | Finishes | Retried step · attempts | Publications |
| --- | --- | --- | --- | --- | --- | --- |
| S1 Transient failure | SUCCEEDED | 3.88 | 8 | 8 | publish ×2 | 1 |
| S2 Retry limit | FAILED | 1.56 | 3 | 3 | search ×2 | 0 |
| S3 Permanent error | FAILED | 1.05 | 3 | 3 | — | 0 |
| S4 Lost publication ACK | SUCCEEDED | 4.37 | 8 | 8 | publish ×2 | 1 |
| S7 Step limit | FAILED | 1.39 | 3 | 3 | — | 0 |
| S9 Changed worker settings | FAILED | 12.47 | 4 | 3 | plan_search ×2 | 0 |

<!-- AUTO-TABLES:faults:END -->

- **S1 and S4** both retry publication. In S1 the first attempt fails before
  the receiver commits. In S4 the receiver commits before the acknowledgment
  is lost and returns the existing registration on retry. Neither case
  produces a duplicate publication.
- **S2 and S3** distinguish retry exhaustion from permanent failure. S2 configures five transient search failures but stops at its lower
  cap of two attempts and reports exhausted retries. S3 stops on the first
  permanent review error.
- **S7 and S9** stop after three logical steps. In S9 the replacement worker
  has a limit of four. The workflow retains its original limit and counts
  both planning attempts as one step.

## Event delivery and cancellation

The [event driver](../experiments/run_events.py) controls when approvals
and cancellations arrive. Eight scenarios test the outcome of each event
sequence. Separate timing trials measure how quickly the job changes state
and when the worker stops.

<!-- AUTO-TABLES:events:START -->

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
| Server · approval received → running | 30 | 0.053 | 0.072 | 0.096 |
| Worker · cancel received → last step finished | 30 | 0.34 | 0.382 | 0.399 |
| Server · cancel received → CANCELLED | 30 | 0.375 | 0.415 | 0.431 |
| Client · approval → exit waiting | 31 | 0.095 | 0.108 | 0.125 |
| Client · cancel → observed CANCELLED | 30 | 0.385 | 0.432 | 0.445 |
| Client · cancel → persisted terminal status | 30 | 0.386 | 0.432 | 0.445 |

The log includes 79 deliveries, with 1 repeat delivery of an existing event ID, 3 late decisions and 5 deliveries after closure. It shows **0 invalid transitions** and **0 terminal mutations**. The outbox has 0 pending deliveries.

<!-- AUTO-TABLES:events:END -->

In [E3](measurements/literature_summary/events_results.json), two deliveries
of the same event ID produce one event row and one decision. E6 verifies that
the waiting job releases its slot before the worker stops. The replacement
worker returns the same approval ID and absolute deadline. The original ID
still works.

### Which event wins?

| Race | Observed ordering | Explanation |
| --- | --- | --- |
| E5 | A barrier releases publication, a repeated decision and cancellation within 1 ms. | Publication is already in flight. The original decision holds and publication succeeds. |
| E7 | The deadline falls 1.998 s into the race. The job reaches its terminal state at 5.767 s. | Publication succeeds despite the deadline and cancellation request. |
| E8 | Decision and cancellation requests start at 1 ms. The deadline falls at 49 ms and the job times out at 55 ms. | The API reports `approved` and `cancel_requested`. Client send times cannot establish when the workflow receives the Signals. |

Each race produces one terminal transition. In E8 two later attempts to change
the result have no effect. These trials demonstrate possible orderings. They
give no estimate of their frequency.

### How quickly does work stop?

The driver waits for an Activity to start before cancelling each of 30 jobs.
With a 400 ms simulated step, work stops within 399 ms of HTTP receipt
in every trial. The median time between the last Activity finish and the
terminal status is 33 ms, based on paired timestamps for each job.

The 30 approval trials use separate jobs. Server timing ends when the
registry records `RUNNING`, which can precede a slot grant. Client timings
include HTTP and polling delays. The extra client approval sample comes from E1.

## Scheduling and overload

### Workload

The [load generator](../experiments/run_load.py) uses three simulated users,
each with a distinct `tenant_id`. Alice submits three times as many jobs as
either Bob or Carol. This lets us test whether one busy user delays the other
two during a burst. All three have the same mix of short and long jobs.

| Simulated user | Short jobs | Long jobs | Jobs per run | Share of arrivals |
| --- | ---: | ---: | ---: | ---: |
| Alice (`alice`) | 60 | 60 | 120 | 60% |
| Bob (`bob`) | 20 | 20 | 40 | 20% |
| Carol (`carol`) | 20 | 20 | 40 | 20% |

**FIFO** selects the oldest eligible job across all users. **Round robin**
(`fair` in the data) rotates among eligible users and picks each user's oldest
job. Both policies use four execution slots, with at most three per user.

For each seed (1, 2 and 3), the generator shuffles the 200 jobs and replays
the same schedule under both policies. The policies take turns running first.
Matching stream hashes confirm that the planned offsets, users, classes and
request keys are identical within each pair. Actual dispatch and admission
times can differ.

| Setting | Main comparison |
| --- | --- |
| Job duration | One search round with six simulated delays of 30 ms each for short jobs or 250 ms each for long jobs. File saving adds no artificial delay. |
| Admission | Up to 64 requests in flight, eight concurrent admission checks, 400 unfinished jobs and a 600 s deadline per job |
| Steady load | One job per second for 40 s |
| Burst | 160 jobs at 80 ms intervals, ending at 52.8 s |
| Recovery | Arrivals stop. The driver waits for all jobs to close and four successive empty scheduler samples. |

Initial wait runs from job registration in SQLite to first execution.
It excludes time in the API admission gate and the wait for a slot after
approval. Queue samples include both new and resuming jobs. Oldest age
measures the current queue interval. Throughput counts completions per
second from first creation to last completion.

A slot stays reserved during provider waits and retry delays. Work share
counts measured Activity seconds including retries and excludes idle time
awaiting approval. Equal turns can therefore yield unequal work shares.

### Scheduling under a burst

<!-- AUTO-TABLES:burst:START -->

Each policy column averages three runs of the same [200-job workload](#workload). Rejections, timeouts, HTTP retries and violations are totals.

| Metric | FIFO | Round robin |
| --- | --- | --- |
| Completed jobs | 200.00 | 200.00 |
| Wait p50, s | 25.47 | 24.04 |
| Wait p95, s | 63.80 | 69.95 |
| Longest wait, s | 67.52 | 74.55 |
| Jobs per second | 1.65 | 1.57 |
| Largest queue | 127.67 | 130.33 |
| Oldest queued job, s | 67.26 | 74.28 |
| Peak steady queue | 1.00 | 1.00 |
| Peak burst queue | 90.67 | 71.00 |
| Drain after burst, s | 69.77 | 76.44 |
| Rejections | 0 | 0 |
| Timeouts | 0 | 0 |
| HTTP retries | 0 | 0 |
| Cap violations | 0 | 0 |

![Queue length and running slots over time for seed 1](queue.svg)

Shading marks the planned burst. The chart shows every queue sample and two-second averages of occupied slots. Dashed lines span gaps longer than four seconds.

Offer lag measures the delay from scheduled to actual dispatch. POST latency includes admission and any retries. The last three columns show each tenant’s share of measured Activity time.

| Seed | Policy | n | Offer lag p95 ms | POST p95 s | Wait p50 s | Wait p95 s | Max s | Oldest s | Jobs/s | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | fifo | 200 | 1.5 | 2.03 | 25.87 | 64.36 | 67.71 | 67.50 | 1.64 | 60.1% | 20.0% | 19.9% |
| 1 | fair | 200 | 1.1 | 2.91 | 26.76 | 73.32 | 78.55 | 78.29 | 1.52 | 60.0% | 20.0% | 20.0% |
| 2 | fifo | 200 | 1.0 | 1.34 | 24.29 | 60.82 | 64.72 | 64.44 | 1.70 | 60.0% | 19.9% | 20.0% |
| 2 | fair | 200 | 1.4 | 3.02 | 24.36 | 70.22 | 74.97 | 74.75 | 1.56 | 59.9% | 20.1% | 20.0% |
| 3 | fifo | 200 | 0.9 | 1.65 | 26.24 | 66.23 | 70.11 | 69.85 | 1.61 | 59.7% | 19.9% | 20.4% |
| 3 | fair | 200 | 1.1 | 1.21 | 21.01 | 66.32 | 70.11 | 69.80 | 1.61 | 59.9% | 20.0% | 20.1% |

Wait runs from creation to first execution, in seconds. Counts sum all three seeds. Each time column averages the three per-run statistics.

| Tenant | Class | FIFO n | p50 | p95 | Max | Fair n | p50 | p95 | Max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| alice | short | 180 | 19.90 | 64.01 | 67.30 | 180 | 38.84 | 71.97 | 74.24 |
| alice | long | 180 | 25.94 | 60.63 | 66.55 | 180 | 46.15 | 70.23 | 73.57 |
| bob | short | 60 | 32.41 | 62.80 | 63.79 | 60 | 14.85 | 33.16 | 34.32 |
| bob | long | 60 | 31.37 | 62.97 | 66.04 | 60 | 12.84 | 32.99 | 34.81 |
| carol | short | 60 | 19.87 | 60.01 | 64.33 | 60 | 11.04 | 31.52 | 33.13 |
| carol | long | 60 | 20.44 | 59.99 | 64.26 | 60 | 13.70 | 31.58 | 33.32 |

For each policy, we calculate a separate p95 wait for each user and job class in each run, then average those percentiles.

- For **Bob and Carol combined**, the mean p95 goes from 61.44 s with FIFO to 32.31 s with round robin (-47.4%).
- For **Alice**, it goes from 62.32 s with FIFO to 71.10 s with round robin (+14.1%).

The overall p95 uses all 200 jobs in each run. Relative to FIFO, round robin changes the mean overall p95 by +9.6% and mean throughput by -5.2%.

<!-- AUTO-TABLES:burst:END -->

### Sampling and interpretation

Each of the six runs contributes at least 20 waits per tenant and class.
In every run, the queue grows during the burst and drains afterwards. All
1,200 jobs succeed. None of the 6,794 samples exceeds either concurrency cap.

The steady queue peaks at one. During the burst, arrivals reach 12.5 jobs/s
against full-run throughput of 1.52–1.70 jobs/s. Sampled peaks of 121–132
jobs occur at 53.53–60.26 s, after the last scheduled arrival. The API can
still admit requests at this point. Drain takes 66.41–80.20 s from burst end.

Four sampling gaps exceed four seconds. In the [longest gap](measurements/sampling_gap/README.md)
(FIFO, seed 1), the queue grows from 45 at 44.35 s to 121 at 60.26 s.
The exact peak and its timing are unknown. Job timestamps still give
individual waits across those gaps.

### Who benefits from round robin?

Bob and Carol have shorter p95 waits in both classes on every seed. Their
combined reduction ranges from 43.4% to 52.4% by seed. Alice's p95 rises in
all six comparisons. Since Alice submits 60% of the jobs, the overall
p95 rises even as the other two users see shorter waits.

Round robin lets the smaller tenants finish earlier. Once only Alice has a
backlog, her three-slot cap can leave a fourth slot idle. The seed 1 chart
shows this effect near the end of the run. It helps explain the throughput
cost. With one priority and no preemption, short jobs can wait behind long
jobs from the same tenant or for a busy slot to open. Neither policy bounds
that delay under continuous overload.

### Additional overload experiments

The [load driver](../experiments/run_load.py) tests three more arrival patterns
and a separate admission limit of four jobs. The two flow trials each offer
120 jobs at 10/s with four slots, two per tenant and room for 200 unfinished jobs.

<!-- AUTO-TABLES:overload:START -->

The single burst uses whole-run work shares. Flow experiments use cumulative shares at the last sample with full capacity and a backlog.

| Stream | Policy | n | Wait p95 s | Peak queue | HTTP retries | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Single burst | fifo | 120 | 90.15 | 113.0 | 0 | 33.4% | 33.3% | 33.3% |
| Single burst | fair | 120 | 90.84 | 113.0 | 0 | 33.3% | 33.4% | 33.3% |
| Balanced flow | fifo | 120 | 40.87 | 91.0 | 0 | 33.3% | 33.3% | 33.4% |
| Balanced flow | fair | 120 | 42.03 | 89.0 | 0 | 34.0% | 32.7% | 33.2% |
| Imbalanced flow | fifo | 120 | 50.67 | 88.0 | 0 | 52.3% | 24.9% | 22.9% |
| Imbalanced flow | fair | 120 | 57.65 | 91.0 | 0 | 33.3% | 34.5% | 32.3% |

The driver reuses the original creation key if HTTP 500 or 503 requires a retry. Each accepted job has exactly one publication in the registry.

With the admission limit set to 4, the API returns **HTTP 429 for 32 of 40** requests. 8 jobs succeed and 0 expire.

<!-- AUTO-TABLES:overload:END -->

- **[Admission](measurements/literature_summary/rejection_results.json).** At 50 ms
  between arrivals, earlier completions free space for eight admissions over
  time. Rejected jobs run no steps. The sampled queue stays empty despite
  p95 POST latency of 2.861 s across 40 requests. The eight admitted jobs have
  a p95 initial wait of 0.215 s. Queue depth alone misses the admission delay.
- **[Simultaneous arrivals](measurements/literature_summary/contention_results.json).**
  All 120 jobs have the same planned offset. With two slots globally and one
  per tenant, the policies differ by less than a second in p95 wait.
  The client concurrency limit delays dispatch by about 2 s at p95.
- **[Balanced flow](measurements/literature_summary/sustained_results.json).**
  With 40 jobs each, all tenants receive roughly a third of the work under
  either policy.
- **[Imbalanced flow](measurements/literature_summary/sustained_fairness_results.json).**
  With 72/24/24 arrivals, Bob and Carol together receive 47.7% of cumulative
  work under FIFO and 66.7% under round robin at the last full-capacity sample
  with a backlog. These shares use unrounded Activity seconds. The samples
  occur at different times (43.35 s with 26 queued versus 32.43 s with 47).
  After drain, both shares reach 36.2%. Rotation changes when work runs.

Across all 13 load runs, 1,928 of 1,960 requests succeed. The scheduler
rejects 32 requests and no jobs expire.

## Live review analysis

The [live experiment](../experiments/run_real_llm.py) uses arXiv for retrieval
and DeepSeek for query planning, evidence assessment and drafting. It allows
one follow-up search and up to three papers per round. The client approves
the draft automatically, so the elapsed time excludes human reading time.

<!-- AUTO-TABLES:live:START -->

[How do researchers evaluate retrieval-augmented generation?](measurements/literature_summary/example_summary.md) · [Per-call data](measurements/literature_summary/real_llm_results.json)

2026-12-21 22:30:53 UTC · `deepseek-chat` · **SUCCEEDED** · 1 publication

| Papers | PDFs | Relevant | Calls | Input tokens | Output tokens | Total tokens | Model s | Total s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | 3 | 3 | 3 | 33,659 | 1,556 | 35,215 | 7.67 | 13.19 |

PDFs count papers with extracted text. The model also sees the abstracts. Model time sums response latencies. Total time includes retrieval, workflow coordination, approval and the final status check.

<!-- AUTO-TABLES:live:END -->

The review compares evaluation methods in table question answering, industrial
due diligence and regulatory question answering. The model judges all three
papers relevant and skips the optional follow-up search. All seven Activities
succeed on their first attempt.

The three model calls take 0.771 s to plan, 2.890 s to assess evidence and
4.010 s to write, or 58.2% of elapsed time. Retrieval takes 4.184 s. The remaining
1.334 s includes coordination, approval, storage and observation. The client
observes success 0.580 s after sending approval. The provider reports token
usage without a billed amount.

The runner verifies that the approved draft, saved file and published text
match. Scientific coverage still needs human review. For example, the
due-diligence excerpt describes human annotation and model judges but ends
before the final results. The draft describes the method without claiming
a score.

## Six design answers

### 1. Where is job state stored?

Temporal stores workflow history, including completed Activity results.
Continue-As-New carries the current phase, evidence, draft, decision, deadline
and limits into the next run. SQLite stores the API view, idempotency keys,
pending deliveries, timings and publication records. The worker saves the
approved Markdown file on the shared data volume.

### 2. What happens if a failure occurs between a state update and publication of the next event?

SQLite commits each new job or deliverable event together with its pending
send. If the API crashes before sending, the relay retries under the original
ID. If the first send succeeds but its acknowledgment is lost, the recipient
deduplicates the retry. After three failed attempts to notify the scheduler
of job completion, an Activity stores the pending `job_done` notification
in SQLite for the relay.

### 3. Which operations may be repeated, and how do you limit the consequences of retries?

Search and LLM calls can repeat when an Activity times out or loses its
result. Timeouts and attempt limits bound retries, but a provider can bill
both calls. Stable IDs let the application deduplicate submissions and events.
Atomic file replacement prevents partial reports. The publication receiver
uses the job ID as a unique key and rejects conflicting content.

### 4. How do you resolve races between cancellation, deadline expiry, and completion?

Temporal orders Signals, timers and results. The first valid approval
decision stands. At a step boundary, cancellation takes precedence if the
workflow also detects expiry. If a publication already in flight succeeds,
the job finishes successfully. Later events cannot change a closed job.

### 5. What ensures fairness, and what happens during sustained overload?

Round robin rotates among eligible tenants and selects the oldest job
within each tenant. Global and per-tenant caps limit concurrent work.
Jobs awaiting approval release their slots but still count toward admission.
Under sustained overload, the backlog grows until the unfinished-job limit
is reached. The API then returns HTTP 429 for new submissions until capacity
opens up. Nonpreemptive scheduling gives no fixed bound on waiting time.

### 6. Which guarantees come from your chosen infrastructure, and which do you implement in application code?

Temporal provides durable history, replay, timers, task delivery and Activity
retries. The application sets retry limits and implements admission control,
fair scheduling, the SQLite outbox, deduplication, approval correlation,
cancellation rules and idempotent publication.
