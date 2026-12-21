# Fieldnotes | Reliability and scheduling of long-running reviews

22 December 2026 · [Reproduce the experiments](../README.md#test-and-reproduce) · [Data and definitions](measurements/literature_summary/README.md) · [Report generator](../experiments/report_gen.py)

## Findings

**One search was enough for the live review.** The agent retrieved three
arXiv papers, used three DeepSeek calls and published the approved draft
once in 13.19 s. The model spent 6.90 s assessing the evidence and
writing the draft, just over half of the total time.

**The interruption point determined the extra work.** Killing the
worker before planning finished added one planning attempt. Killing it
after planning finished added none. Losing a publication acknowledgment
resulted in a second call and one logical registration.

**Fair scheduling changed whose jobs had to wait.** Across three matched
seeds, round robin reduced the mean per-class p95 wait for the two smaller
tenants by 47.4%. The largest tenant's corresponding wait rose by 14.1%.
The mean overall p95 increased from 63.80 s to 69.95 s. For this workload,
round robin is a reasonable choice when protecting smaller tenants is the
priority. FIFO had higher throughput.

## Environment and method

The experiments ran on 22 December 2026 in Moscow time (UTC+3). The
machine started with empty Docker volumes and a fresh build. Interactive
trials used the main workspace. The following measurements come from
the isolated experiment runner. Each pair of policies ran sequentially.
The JSON records use UTC for absolute timestamps.

| Layer | Configuration used for this series |
| --- | --- |
| Host | Windows with Docker Desktop, Linux amd64 containers, 8 logical CPUs and 7.61 GiB available to Docker |
| Container runtime | Docker Engine 26.1.1 and Compose 2.27.0 |
| Application | Python 3.13.5, Debian Bookworm, FastAPI 0.165.0, SQLite in WAL mode |
| Orchestration | Temporal CLI 1.10.1, dev server 1.32.2, Python SDK 1.36.1 |
| Build inputs | [Container image](../Dockerfile), [Compose services](../docker-compose.yml), [pinned packages](../requirements.txt) |

The API and worker ran in separate processes. Each suite had a unique
Temporal task queue and SQLite registry. Each scheduling run also had a
fresh scheduler and data directory. The interactive application used a
persistent Temporal volume. A separate `test-temporal` server held the
experiments' history in memory and stayed available during every worker
restart. The restart tests establish recovery after losing a worker.
Recovery after losing the server, its storage or the host was outside scope.

The agent plans a search, retrieves papers and decides whether another
search would improve coverage. It then builds an outline, drafts a review,
waits for approval, saves the approved text and registers the publication.
There are seven agent Activities on a single pass. State projection writes
run separately. The step budget and search limit bound the decision loop.

The live run used arXiv and DeepSeek. The remaining experiments substituted
deterministic adapters for those two services. They exercised the same HTTP
API, Temporal workflows, retries, timers, registry and publication receiver.
An automated client submitted the approval events for these measurements.

The 65-test integration suite passed. It exercises job
idempotency, durable event delivery, races, history rollover, deadlines
and resource caps. The [teardown record](measurements/literature_summary/integration_cleanup.json)
shows a successful exit and zero running workflows left on the suite's
queue. The [140 unit tests](../tests/unit/) cover scheduling, retry
accounting, deferred completion delivery and metric calculations. The fault and
event experiments separately killed and replaced workers.

## Measurements

The [report generator](../experiments/report_gen.py) builds the tables and
chart from the [raw records](measurements/literature_summary/). Latencies
are in seconds unless labeled otherwise. Percentiles use linear interpolation
between adjacent sorted observations. The underlying records retain more
precision than the displayed values.

<!-- AUTO-TABLES:START -->

### Recovery and idempotency

| Scenario | Outcome | Total s | Started | Finished | Retried step · attempts | Publications |
| --- | --- | --- | --- | --- | --- | --- |
| S0 Baseline | SUCCEEDED | 2.87 | 7 | 7 | — | 1 |
| S1 Transient failure | SUCCEEDED | 3.93 | 8 | 8 | publish ×2 | 1 |
| S2 Retry limit | FAILED | 1.64 | 3 | 3 | search ×2 | 0 |
| S3 Permanent error | FAILED | 1.01 | 3 | 3 | — | 0 |
| S4 Lost publication ACK | SUCCEEDED | 4.33 | 8 | 8 | publish ×2 | 1 |
| S5 Restart during approval | SUCCEEDED | 13.25 | 7 | 7 | — | 1 |
| S6 Restart during planning | SUCCEEDED | 29.55 | 8 | 7 | plan_search ×2 | 1 |
| S7 Step limit | FAILED | 1.45 | 3 | 3 | — | 0 |
| S8 Restart after planning | SUCCEEDED | 18.00 | 7 | 7 | — | 1 |
| S9 Changed worker settings | FAILED | 12.45 | 4 | 3 | plan_search ×2 | 0 |

Started counts physical attempts recorded before the call. Finished includes successful and failed returns. A worker kill can leave an attempt without a duration. S5 compared the SHA-256 digests of the draft before shutdown, the copy read during the outage and the published report. All three matched.

S5, S6 and S8 have controls with matching delays. S5 uses S0. The [additional controls](measurements/literature_summary/controls_results.json) retain the long steps in S6 and the five-second pause in S8. Each comparison uses one job per condition.

| Run | Uninterrupted s | Restarted s | Difference s |
| --- | --- | --- | --- |
| S5 | 2.873 | 13.251 | +10.378 |
| S6 | 18.439 | 29.549 | +11.110 |
| S8 | 7.810 | 18.004 | +10.194 |

Recovery times in seconds. The S5 kill-to-ready interval includes the offline read. Only a live query counts as recovery.

| Run | Kill → ready | Ready → first step | Ready → waiting | Ready → terminal | Extra calls |
| --- | --- | --- | --- | --- | --- |
| S5 | 5.99 | 4.4 | 4.23 | 5.34 | 0 |
| S6 | 1.99 | 8.68 | 23.96 | 27.11 | 1 |
| S8 | 1.96 | 11.94 | 13.72 | 14.32 | 0 |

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
| Server · approval received → running | 30 | 0.053 | 0.072 | 0.096 |
| Worker · cancel received → last step finished | 30 | 0.34 | 0.382 | 0.399 |
| Server · cancel received → CANCELLED | 30 | 0.375 | 0.415 | 0.431 |
| Client · approval → exit waiting | 31 | 0.095 | 0.108 | 0.125 |
| Client · cancel → observed CANCELLED | 30 | 0.385 | 0.432 | 0.445 |
| Client · cancel → persisted terminal status | 30 | 0.386 | 0.432 | 0.445 |

Of 79 deliveries, 1 repeated an event ID, 3 arrived too late for a decision and 5 arrived after closure. The log shows **0 invalid transitions** and **0 terminal mutations**. The outbox had 0 pending deliveries.

### Scheduling under a burst

Each policy column averages three runs of 200 jobs. Rejections, timeouts, HTTP retries and violations are totals.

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

Compared with FIFO, round robin changed the mean of the per-class p95 waits by **-47.4% for Bob and Carol** and **+14.1% for Alice**. Each class and seed has equal weight in these comparisons. Across all jobs, the mean run-level p95 changed by +9.6% and throughput by -5.2%.

![Queue length and running slots over time for seed 1](queue.svg)

The shaded band marks the planned burst. The top panel uses every sample. The lower panel averages slot counts in two-second windows and marks the final empty sample for each policy. Dashed segments bridge observations more than four seconds apart. No samples were imputed.

Offer lag measures how late the driver started each request relative to its scheduled time. POST latency runs from the first request to the admission response, including retries. The last three columns show each tenant’s share of timed Activity work.

| Seed | Policy | n | Offer lag p95 ms | POST p95 s | Wait p50 s | Wait p95 s | Max s | Oldest s | Jobs/s | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | fifo | 200 | 1.5 | 2.03 | 25.87 | 64.36 | 67.71 | 67.50 | 1.64 | 60.1% | 20.0% | 19.9% |
| 1 | fair | 200 | 1.1 | 2.91 | 26.76 | 73.32 | 78.55 | 78.29 | 1.52 | 60.0% | 20.0% | 20.0% |
| 2 | fifo | 200 | 1.0 | 1.34 | 24.29 | 60.82 | 64.72 | 64.44 | 1.70 | 60.0% | 19.9% | 20.0% |
| 2 | fair | 200 | 1.4 | 3.02 | 24.36 | 70.22 | 74.97 | 74.75 | 1.56 | 59.9% | 20.1% | 20.0% |
| 3 | fifo | 200 | 0.9 | 1.65 | 26.24 | 66.23 | 70.11 | 69.85 | 1.61 | 59.7% | 19.9% | 20.4% |
| 3 | fair | 200 | 1.1 | 1.21 | 21.01 | 66.32 | 70.11 | 69.80 | 1.61 | 59.9% | 20.0% | 20.1% |

The largest p95 offer lag was 0.001 s for FIFO on seed 1. Paired runs share the same scheduled stream. Differences in actual dispatch and admission times also contribute to the observed waits.

Waiting time in seconds from creation to first execution. Counts sum the observations across seeds. Each time is the mean of three per-run statistics.

| Tenant | Class | FIFO n | p50 | p95 | Max | Fair n | p50 | p95 | Max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| alice | short | 180 | 19.90 | 64.01 | 67.30 | 180 | 38.84 | 71.97 | 74.24 |
| alice | long | 180 | 25.94 | 60.63 | 66.55 | 180 | 46.15 | 70.23 | 73.57 |
| bob | short | 60 | 32.41 | 62.80 | 63.79 | 60 | 14.85 | 33.16 | 34.32 |
| bob | long | 60 | 31.37 | 62.97 | 66.04 | 60 | 12.84 | 32.99 | 34.81 |
| carol | short | 60 | 19.87 | 60.01 | 64.33 | 60 | 11.04 | 31.52 | 33.13 |
| carol | long | 60 | 20.44 | 59.99 | 64.26 | 60 | 13.70 | 31.58 | 33.32 |

### Additional overload experiments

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

With the admission limit set to 4, the API returned **HTTP 429 for 32 of 40** requests. 8 succeeded and 0 expired.

### Live arXiv and DeepSeek

[How do researchers evaluate retrieval-augmented generation?](measurements/literature_summary/example_summary.md) · [Per-call data](measurements/literature_summary/real_llm_results.json)

2026-12-21 22:30:53 UTC · `deepseek-chat` · **SUCCEEDED** · 1 publication

| Papers | PDFs | Relevant | Calls | Input tokens | Output tokens | Total tokens | Model s | Total s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | 3 | 3 | 3 | 33,659 | 1,556 | 35,215 | 7.67 | 13.19 |

PDFs count papers with extracted text. The model also sees the abstracts. Model time sums response latencies. Total time includes retrieval, workflow coordination, approval and the final status check.

<!-- AUTO-TABLES:END -->

## Live review analysis

The [live run](measurements/literature_summary/real_llm_results.json)
asked how researchers evaluate retrieval-augmented generation. All seven
agent Activities completed on their first attempt. The model marked the
three papers relevant and chose to draft immediately. The search budget
still allowed a follow-up round.

| Component | Elapsed time | Evidence |
| --- | ---: | --- |
| Plan the query | 0.771 s | First DeepSeek response |
| Retrieve evidence | 4.184 s | One arXiv search with three PDF excerpts |
| Assess the papers and write the review | 6.900 s | DeepSeek responses of 2.890 s and 4.010 s |
| Remaining wall time | 1.334 s | Coordination, local processing, approval, storage and observation |
| Total | 13.189 s | Submission through observation of the final result |

Model calls accounted for 7.671 s (58.2%) of elapsed time. The three
authenticated responses reported 33,659 input tokens and 1,556 output
tokens. The provider supplied no billed amount. The client observed success
0.580 s after initiating automatic approval. A human review would introduce a separate, variable delay.

The [published review](measurements/literature_summary/example_summary.md)
compares table question answering, industrial due diligence and regulatory
question answering. All three sources supplied bounded PDF excerpts.
For example, the excerpt on due diligence described human annotation and
model judges but ended before the final results. The review distinguishes
what the studies measured from scores that the excerpts could not establish.

The workflow and API both reported success. The receiver registered
`job-810d7bc27c474c69beeba7a67fc806c1` once. The saved
Markdown matches the recorded SHA-256 digest of the approved draft. The
runner also checked the published text against that draft. These checks
establish that publication preserved the text. A single query, partial
documents and automatic approval leave scientific quality and coverage
open to human review.

## Simulated recovery and idempotency

The [fault driver](../experiments/run_failures.py) records a step start
before injecting a failure. This distinguishes a killed attempt from a
step that never ran. The driver also waits for the workflow result and
compares it with the API's terminal state. The [attempt records](measurements/literature_summary/failures_results.json)
include both successful and failed returns.

### Retry decisions and side effects

The fault suite configured a 10 s timeout per Activity attempt. The usual
retry policy permits three attempts in total. The first retry waits 1 s,
then the delay doubles up to a 10 s ceiling. Permanent errors stop retries.
S2 set a lower limit to force exhaustion.

| Check | Observation | Interpretation |
| --- | --- | --- |
| Transient publication failure, S1 | One failed attempt and one success. Completion took 3.934 s against 2.873 s for S0. | The retry added one physical call and 1.061 s to observed completion. |
| Exhausted search, S2 | The search would fail five times. The recorded cap stopped it after two attempts. | The terminal error named search and reported exhausted retries. No publication occurred. |
| Permanent review error, S3 | Review failed on its first attempt. | The workflow stopped without spending another attempt on a permanent failure. |
| Lost acknowledgment, S4 | The first call committed the publication and then returned an error. The second returned the stored registration. Total time was 4.325 s. | One extra call, zero duplicate logical side effects. The receiver rejects conflicting text for an existing key. |
| Step budget, S7 and S9 | Both stopped after three logical steps. S9 restarted with a worker setting of four and repeated planning once. | Workflow history retained the original budget. A retry of an interrupted step does not consume another logical step. |

A tool or model could have completed work remotely before a worker died.
Missing confirmation leaves that external outcome uncertain. Retrying can
repeat provider work and incur charges. The fault suite used no paid tokens.
Its recovery overhead is reported in physical calls. This distinguishes
the cost of repeated computation from the count of stored publications.

### What the replacement worker did

Completion runs from persisted job creation to its terminal timestamp.
The ready marker is written just before the worker begins polling. The
first step after readiness is the first logged agent Activity on the
replacement worker. Waiting for an approval, the remaining timeout of a
lost attempt and delivery of a workflow task can all affect this interval.

- **S5, waiting for approval.** The driver confirmed that the slot had
  been released, killed the worker and read the draft from SQLite. The
  offline read is part of the 5.99 s kill-to-ready interval. A live query
  observed the same pending approval 4.23 s after readiness. The next step
  began at 4.40 s, following approval. No step was repeated.
- **S6, in-flight planning.** Attempt one started without a recorded
  finish. Attempt two began 8.68 s after readiness. No subsequent step
  repeated. Compared with an uninterrupted long job, the observed
  end-to-end difference was 11.110 s.
- **S8, between planning and search.** The worker died during a durable
  five-second pause. Search started automatically 11.94 s after readiness.
  The log contains one planning attempt and one search attempt. The
  control retained the same pause, and the difference was 10.194 s.

The [controls](measurements/literature_summary/controls_results.json)
hold long steps at 3 s and short steps at 0.4 s. The S8 delay exceeds
the planned pause, so that timer alone cannot explain the interval.
The observations include restart, scheduling and polling effects. One
pair per fault supports a check of the recovery path and gives a timing
example. It does not estimate a tail percentile for recovery.

## Event delivery and cancellation

### Delivery, restart and late decisions

The [eight scenarios and latency trials](measurements/literature_summary/events_results.json)
produced 79 delivery records. E1 approved a pending draft and the job
succeeded. E2 received no decision and reached its deadline. In E3 two
deliveries of one event ID produced a single event row, one decision and
one publication. The second delivery received a deduplicated response.
That response and the repeated event ID refer to the same duplicate.

Three decisions arrived after the first decision had been fixed. Five
events arrived after closure. In E4 approval after cancellation left the
job cancelled. There were no invalid transitions, terminal mutations or
outstanding deliveries. In E6 the driver verified that the waiting draft
was durable and its execution slot free before killing the worker. After
a restart the workflow reported the original approval ID and absolute
deadline. Approving that ID yielded one publication.

### Which event won?

| Race | Evidence from the recorded timestamps | Outcome |
| --- | --- | --- |
| E5 | A barrier released publication, a repeated decision and cancellation within 1 ms. The publication call was already running. | Success with one publication. The first decision stayed fixed. |
| E7 | Publication was in flight at the deadline, 1.998 s into the race. The terminal timestamp was 5.767 s. | Publication succeeded once despite the intervening deadline and cancellation request. |
| E8 | The first decision and cancellation requests both started at 1 ms. The deadline was at 49 ms. The terminal transition followed at 55 ms. | The job timed out without publishing. Both later mutation attempts left the result unchanged. |

Each race recorded exactly one terminal transition. In E8 the API reported
`approved` and `cancel_requested`. The client start times do not establish
when the workflow observed either Signal. Cancellation takes precedence
if both conditions are visible at the same normal boundary. A deadline
can take effect first. The three trials show possible orderings.
They do not estimate the probability of each outcome.

### How quickly does work stop?

The 30 approval jobs and 30 cancellation jobs were independent. Server
latency starts when the HTTP handler timestamps the event. Approval
reached the recorded `RUNNING` state within 72 ms at p95. The scheduler
can still require a resumed job to wait for a slot. The client series
includes E1, bringing its approval count to 31, and includes HTTP response
and polling time.

The driver waited for an actual Activity start before cancelling each
job. The collector matched starts and finishes by job ID, workflow run,
Activity ID and attempt. All 30 jobs went from `RUNNING` to `CANCELLED`.
With a 400 ms simulated step, the last Activity finished at most 399 ms
after HTTP receipt. In every sample the final step ended before the
recorded terminal transition. Subtracting timestamps within each job
gives a median delay of 33 ms from step finish to status recording.

An in-flight operation and its retry policy can finish before the workflow
checks cancellation again. A late draft cannot trigger a new step beyond
that check. A saved file may remain if publication never starts. This test
service leaves a committed publication in place without compensation.

## Scheduling and overload

### Input and measurement boundaries

The primary [load generator](../experiments/run_load.py) offered the same
ordered stream to FIFO and round robin for each of seeds 1, 2 and 3. The
first policy alternated across seeds. Each run records the stream hash,
job classes, tenants, keys and planned offsets so the two schedules can
be compared. Actual request timing can still vary. The client allows 64 requests
in flight. The API processes at most eight admission checks concurrently.

| Setting | Main comparison |
| --- | --- |
| Workload per run | 200 jobs, 120 from Alice, 40 from Bob and 40 from Carol |
| Job classes | Half short and half long within each tenant, one search round per job |
| Delay per simulated step | 30 ms short and 250 ms long, six delays per job and no artificial delay on file save |
| Limits | Four global slots, three per tenant, 400 unfinished jobs, 600 s deadline |
| Steady arrivals | One request per second for 40 seconds |
| Burst | 160 requests at 80 ms intervals, ending at 52.8 s |
| Recovery | No further arrivals, all jobs closed and four successive empty scheduler samples |

Initial wait runs from registry creation to first execution. Time in the
HTTP admission gate before creation is visible in POST latency. A second
wait for a slot after approval does not change initial wait. Queue samples
include new jobs and approved continuations. Oldest age measures time in
the current queue interval. Throughput divides completions by elapsed time
from the earliest creation to the latest completion.

A running slot reserves one sequential execution segment. It can include
retry delays and time spent waiting for a provider. Work share is each
tenant's fraction of measured Activity seconds, including retries. It
excludes idle approval time. A long job can contribute more work than a
short job even if both receive the same number of turns.

### Sampling and interpretation

All six runs met the same criteria. Each tenant and class contributed
at least 20 waits, the sampled queue grew during the burst, and the
backlog drained. The analysis uses all three pairs. No run was excluded.

The steady queue peaked at one in each run. The burst offered 12.5 jobs/s,
well above observed full-run throughput of 1.52–1.70 jobs/s. Sampled peaks
of 121–132 queued jobs occurred 53.53–60.26 s after the start. All came
after the last scheduled arrival at 52.8 s. The API can still be admitting
requests at this point. The time from burst end to a confirmed empty
system ranged from 66.41 to 80.20 s.

All 1,200 primary jobs succeeded and each produced one publication.
None of the 6,794 scheduler samples exceeded either concurrency cap.
Four intervals between samples exceeded four seconds. The [longest sampling gap](measurements/sampling_gap/README.md),
from 44.35 to 60.26 s under FIFO on seed 1, spans the end of the burst.
The observed queue rose from 45 to 121 across that gap. The dashed line
connects observations and cannot establish the exact peak or its time.
This also limits comparisons of within-burst peaks. Initial waits come
directly from job timestamps and remain measurable across those gaps.

| Change in mean p95 under round robin | Short jobs | Long jobs | Matched comparisons |
| --- | ---: | ---: | --- |
| Alice | +7.96 s | +9.60 s | Higher p95 in all six |
| Bob | −29.64 s | −29.98 s | Lower p95 in all six |
| Carol | −28.49 s | −28.68 s | Lower p95 in all six |

Differences above use the displayed class means. For the headline
comparison, averaging the twelve unrounded p95 values for Bob and Carol
(two users, two classes and three seeds) gives 61.44 s under FIFO and
32.31 s under round robin. Alice's six values average 62.32 s and 71.10 s.
These are means of group percentiles. The overall row instead computes
one p95 across 200 jobs per run and then averages the three results.
The reduction for Bob and Carol held on every seed, ranging from 43.4%
to 52.4%. This range describes variation between trials.

Alice submitted 60% of the jobs and consumed 59.7–60.1% of measured work
after drain. Rotation gave smaller tenants earlier access to slots. As
their queues emptied, Alice could use at most three of four slots. The
seed 1 plot shows this three-slot tail under round robin. The fourth slot
could sit idle even with a backlog, which helps explain the throughput
cost. With three seeds, these comparisons describe this workload.

The scheduler has one priority level and does not preempt a segment.
A short job may wait behind long jobs within its own tenant or until an
active segment yields. Round robin offers turns to eligible tenants.
It cannot guarantee a fixed wait for a particular short job. Introducing
short-job priority would require a mechanism such as aging to keep long
jobs from being displaced indefinitely.

### Additional pressure tests

The 13 load runs cover 1,960 requests, 1,928 successes with one publication
each, 32 rejections and zero expired jobs. The six primary runs account
for 1,200 requests, the admission test for 40, and three additional pairs
for 720.

The [admission trial](measurements/literature_summary/rejection_results.json)
offered 40 short requests at 50 ms intervals. With room for four unfinished
jobs, the scheduler admitted eight over time as earlier work finished.
The other 32 requests received HTTP 429. None started an agent step or
produced a publication. The p95 response time across all 40 creation
requests was 2.861 s. The p95 initial wait for the eight accepted jobs
was 0.215 s. The sampled queue stayed empty. Measuring only queue length would
miss delays at the HTTP interface.

In the [single-burst trial](measurements/literature_summary/contention_results.json)
all 120 arrivals had the same planned offset. Two global slots and one
slot per tenant limited parallel work. Both policies served all three
tenants. Initial p95 wait was 90.15 s for FIFO and 90.84 s for round robin.
The client allowed 64 requests in flight, so the p95 delay in starting an
HTTP request was 2.046 s and 2.041 s respectively. One pair reveals
little difference between policies under these conditions.

The two flow trials offered 120 jobs at 10 per second, with four global
slots, up to two per tenant and room for 200 unfinished jobs. For each
run the driver recorded cumulative work at the last sample with a full
set of slots and a backlog.

- In the [balanced mix](measurements/literature_summary/sustained_results.json),
  all three tenants submitted 40 jobs. Each received between 32.7% and
  34.0% of the work at the observation point. Both policies made progress
  across all tenants.
- In the [imbalanced mix](measurements/literature_summary/sustained_fairness_results.json),
  Alice submitted 72 jobs, Bob 24 and Carol 24. Bob and Carol together
  received 47.7% of measured work under FIFO and 66.7% under round robin
  at the last full-capacity sample with a backlog. After drain both shares
  were 36.2%. These combined shares use the recorded seconds before
  rounding individual shares for the table.

The observation points differ. FIFO still had 26 queued jobs at 43.35 s,
while round robin had 47 at 32.43 s. These cumulative shares describe
progress at the same scheduler condition at different times. The aggregate
p95 wait rose from 50.67 s to 57.65 s. A single finite pair cannot establish
a maximum wait under continuous arrivals.

## Six design answers

1. **Where does progress survive?** Temporal records workflow inputs,
   timers, Signals and completed Activity results. Continue-as-new carries
   the current phase, papers, draft, pending decision, absolute deadline
   and recorded limits into the next history. SQLite holds the API view,
   job keys, pending deliveries, timing records and publications. The
   approved Markdown file also has a job-specific path.
2. **What if a crash interrupts the next send?** The API commits a new
   job and its pending submission together. It also stores an event and
   its delivery record atomically. A relay retries unresolved sends under
   their original IDs. A crash after sending can cause redelivery. Temporal
   replays committed workflow history. The SQLite and Temporal commits
   remain separate. If the scheduler cannot receive a completion Signal
   after three attempts, an Activity stores it in SQLite for the API relay.
   The scheduler ignores duplicate completions for a finished job.
3. **Which work can repeat?** An external call can finish without a durable
   acknowledgment. Activity timeouts and retry limits bound the repeated
   work. Replacing a file atomically avoids partial reports. A unique job
   ID at the receiving service protects a single logical registration.
   This guarantee depends on retaining the receiver's database.
4. **How do competing outcomes resolve?** Temporal orders Signals, timers
   and results. The first valid decision fixes approval. At a normal step
   boundary cancellation takes precedence over expiry. The deadline covers
   the queue, approval and slot reacquisition. A successful publication
   already in flight wins. Closed jobs cannot transition again.
5. **How do tenants share capacity?** FIFO selects the oldest eligible
   job globally. Round robin rotates across eligible tenants and takes
   the oldest job within each tenant. Approved jobs retain their admission
   age. All priorities are zero. Approval releases execution capacity but
   still counts against admission. Once the unfinished-job budget is full,
   the API responds with HTTP 429.
6. **Which layer enforces each guarantee?** Temporal supplies history,
   replay, durable timers, task delivery and Activity retries. The
   application supplies submission and event deduplication, the SQLite
   outbox, approval correlation, cancellation boundaries, resource limits,
   fair dispatch and idempotent publication.
