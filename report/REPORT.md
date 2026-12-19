# Fieldnotes | Reliability and scheduling of long-running reviews

19 December 2026 · [Reproduce the experiments](../README.md#test-and-reproduce) · [Data and definitions](measurements/literature_summary/README.md) · [Automated checks](../experiments/validate_results.py)

## Findings

**A real retrieval failure put recovery to the test.** Search needed two
attempts in the live review. The workflow reused its plan, finished the
review and published the approved text once. Retrieval accounted for
86.8% of end-to-end time.

**The interruption point determined the extra work.** Killing the
worker before planning finished added one planning attempt. Killing it
after planning finished added none. Losing a publication acknowledgment
resulted in a second call and one logical registration.

**Fair scheduling changed whose jobs had to wait.** Across three matched
seeds, round robin reduced the mean per-class p95 wait for the two smaller
tenants by 47.3%. The largest tenant's corresponding wait rose by 14.8%.
The mean overall p95 increased from 61.92 s to 68.68 s. For this workload,
round robin is a reasonable choice when protecting smaller tenants is the
priority. FIFO had higher throughput.

## Environment and method

This series started from empty application and Temporal volumes. The API
reported zero submitted, running, waiting and completed jobs after startup.
The old experiment outputs were removed before the first request. The
experiments ran sequentially, including the two policies in each comparison.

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

All 65 integration tests passed in 367.40 s. They exercise job
idempotency, durable event delivery, races, history rollover, deadlines
and resource caps. The [teardown record](measurements/literature_summary/integration_cleanup.json)
shows a successful exit and zero running workflows left on the suite's
queue. The recovery and event experiments separately killed and replaced
workers. The final offline run passed 163 unit tests, Ruff and the
measurement checks for the 13 load runs included in the tables.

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
| S0 Baseline | SUCCEEDED | 4.04 | 7 | 7 | — | 1 |
| S1 Transient failure | SUCCEEDED | 5.10 | 8 | 8 | publish ×2 | 1 |
| S2 Retry limit | FAILED | 1.57 | 3 | 3 | search ×2 | 0 |
| S3 Permanent error | FAILED | 1.09 | 3 | 3 | — | 0 |
| S4 Lost publication ACK | SUCCEEDED | 4.50 | 8 | 8 | publish ×2 | 1 |
| S5 Restart during approval | SUCCEEDED | 14.27 | 7 | 7 | — | 1 |
| S6 Restart during planning | SUCCEEDED | 29.79 | 8 | 7 | plan_search ×2 | 1 |
| S7 Step limit | FAILED | 1.58 | 3 | 3 | — | 0 |
| S8 Restart after planning | SUCCEEDED | 18.08 | 7 | 7 | — | 1 |
| S9 Changed worker settings | FAILED | 12.46 | 4 | 3 | plan_search ×2 | 0 |

Started counts physical attempts recorded before the call. Finished includes successful and failed returns. A worker kill can leave an attempt without a duration. S5 compared the SHA-256 digests of the draft before shutdown, the copy read during the outage and the published report. All three matched.

S5, S6 and S8 have controls with matching delays. S5 uses S0. The [additional controls](measurements/literature_summary/controls_results.json) retain the long steps in S6 and the five-second pause in S8. Each comparison uses one job per condition.

| Run | Uninterrupted s | Restarted s | Difference s |
| --- | --- | --- | --- |
| S5 | 4.037 | 14.271 | +10.234 |
| S6 | 18.587 | 29.786 | +11.199 |
| S8 | 7.959 | 18.078 | +10.119 |

Recovery times in seconds. The S5 kill-to-ready interval includes the offline read. Only a live query counts as recovery.

| Run | Kill → ready | Ready → first step | Ready → waiting | Ready → terminal | Extra calls |
| --- | --- | --- | --- | --- | --- |
| S5 | 6.69 | 4.35 | 4.19 | 5.31 | 0 |
| S6 | 7.3 | 3.31 | 18.69 | 22.36 | 1 |
| S8 | 2.91 | 11.01 | 12.96 | 13.55 | 0 |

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
| Server · approval received → running | 30 | 0.048 | 0.07 | 0.099 |
| Worker · cancel received → last step finished | 30 | 0.345 | 0.382 | 0.399 |
| Server · cancel received → CANCELLED | 30 | 0.373 | 0.415 | 0.424 |
| Client · approval → exit waiting | 31 | 0.091 | 0.126 | 0.149 |
| Client · cancel → observed CANCELLED | 30 | 0.382 | 0.422 | 0.43 |
| Client · cancel → persisted terminal status | 30 | 0.386 | 0.426 | 0.444 |

Of 79 deliveries, 1 repeated an event ID, 3 arrived too late for a decision and 5 arrived after closure. The log shows **0 invalid transitions** and **0 terminal mutations**. The outbox had 0 pending deliveries.

### Scheduling under a burst

Each policy column averages three runs of 200 jobs. Rejections, timeouts, HTTP retries and violations are totals.

| Metric | FIFO | Round robin |
| --- | --- | --- |
| Completed jobs | 200.00 | 200.00 |
| Wait p50, s | 25.09 | 22.64 |
| Wait p95, s | 61.92 | 68.68 |
| Longest wait, s | 65.90 | 72.69 |
| Jobs per second | 1.67 | 1.58 |
| Largest queue | 124.67 | 131.00 |
| Oldest queued job, s | 65.65 | 72.31 |
| Peak steady queue | 0.67 | 0.67 |
| Peak burst queue | 61.33 | 104.00 |
| Drain after burst, s | 68.63 | 74.94 |
| Rejections | 0 | 0 |
| Timeouts | 0 | 0 |
| HTTP retries | 0 | 0 |
| Cap violations | 0 | 0 |

Compared with FIFO, round robin changed the mean of the per-class p95 waits by **-47.3% for Bob and Carol** and **+14.8% for Alice**. Each class and seed has equal weight in these comparisons. Across all jobs, the mean run-level p95 changed by +10.9% and throughput by -5.3%.

![Queue length and running slots over time for seed 1](queue.svg)

The shaded band marks the planned burst. The top panel uses every sample. The lower panel averages slot counts in two-second windows and marks the final empty sample for each policy. Dashed segments bridge observations more than four seconds apart. No samples were imputed.

Offer lag measures how late the driver started each request relative to its scheduled time. POST latency runs from the first request to the admission response, including retries. The last three columns show each tenant’s share of timed Activity work.

| Seed | Policy | n | Offer lag p95 ms | POST p95 s | Wait p50 s | Wait p95 s | Max s | Oldest s | Jobs/s | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | fifo | 200 | 6.5 | 3.27 | 28.62 | 69.78 | 73.49 | 73.20 | 1.56 | 60.0% | 20.1% | 19.9% |
| 1 | fair | 200 | 1.1 | 3.00 | 24.24 | 71.88 | 76.05 | 75.65 | 1.53 | 59.8% | 20.1% | 20.0% |
| 2 | fifo | 200 | 0.8 | 2.72 | 23.77 | 59.40 | 63.76 | 63.54 | 1.71 | 60.0% | 20.0% | 20.0% |
| 2 | fair | 200 | 0.8 | 1.13 | 21.98 | 68.11 | 72.36 | 71.99 | 1.60 | 60.0% | 20.0% | 20.0% |
| 3 | fifo | 200 | 0.7 | 1.25 | 22.88 | 56.56 | 60.45 | 60.20 | 1.74 | 60.0% | 20.0% | 20.0% |
| 3 | fair | 200 | 0.8 | 3.08 | 21.69 | 66.06 | 69.65 | 69.30 | 1.62 | 59.9% | 20.1% | 20.0% |

The largest p95 offer lag was 0.006 s for FIFO on seed 1. Paired runs share the same scheduled stream. Differences in actual dispatch and admission times also contribute to the observed waits.

Waiting time in seconds from creation to first execution. Counts sum the observations across seeds. Each time is the mean of three per-run statistics.

| Tenant | Class | FIFO n | p50 | p95 | Max | Fair n | p50 | p95 | Max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| alice | short | 180 | 19.50 | 62.31 | 65.67 | 180 | 37.46 | 70.58 | 72.38 |
| alice | long | 180 | 25.65 | 59.42 | 64.90 | 180 | 45.24 | 69.15 | 71.80 |
| bob | short | 60 | 32.00 | 61.08 | 61.91 | 60 | 14.34 | 32.52 | 33.51 |
| bob | long | 60 | 30.71 | 61.13 | 64.52 | 60 | 11.78 | 32.25 | 34.03 |
| carol | short | 60 | 19.43 | 58.41 | 62.58 | 60 | 10.65 | 30.55 | 32.11 |
| carol | long | 60 | 19.77 | 58.40 | 62.74 | 60 | 12.76 | 30.56 | 32.66 |

### Additional overload experiments

The single burst uses whole-run work shares. Flow experiments use cumulative shares at the last sample with full capacity and a backlog.

| Stream | Policy | n | Wait p95 s | Peak queue | HTTP retries | alice | bob | carol |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Single burst | fifo | 120 | 99.47 | 113.0 | 0 | 33.5% | 32.8% | 33.7% |
| Single burst | fair | 120 | 86.55 | 111.0 | 0 | 33.2% | 33.4% | 33.3% |
| Balanced flow | fifo | 120 | 39.54 | 87.0 | 0 | 33.2% | 33.6% | 33.2% |
| Balanced flow | fair | 120 | 41.97 | 91.0 | 0 | 33.8% | 32.7% | 33.4% |
| Imbalanced flow | fifo | 120 | 48.81 | 93.0 | 0 | 51.9% | 24.9% | 23.2% |
| Imbalanced flow | fair | 120 | 55.03 | 91.0 | 0 | 35.6% | 33.4% | 31.0% |

The driver reuses the original creation key if HTTP 500 or 503 requires a retry. Each accepted job has exactly one publication in the registry.

With the admission limit set to 4, the API returned **HTTP 429 for 31 of 40** requests. 9 succeeded and 0 expired.

### Live arXiv and DeepSeek

[How do researchers evaluate retrieval-augmented generation?](measurements/literature_summary/example_summary.md) · [Per-call data](measurements/literature_summary/real_llm_results.json)

2026-12-19 11:52:26 UTC · `deepseek-chat` · **SUCCEEDED** · 1 publication

| Papers | PDFs | Relevant | Calls | Input tokens | Output tokens | Total tokens | Model s | Total s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | 2 | 3 | 3 | 23,596 | 1,300 | 24,896 | 7.59 | 74.68 |

PDFs count papers with extracted text. The model also sees the abstracts. Model time sums response latencies. Total time includes retrieval, workflow coordination, approval and the final status check.

<!-- AUTO-TABLES:END -->

## Live review analysis

The agent investigated how researchers evaluate retrieval-augmented
generation. The [attempt history](measurements/literature_summary/real_llm_results.json)
records one failure and seven completions. Search attempt one failed after
30.064 s. Attempt two succeeded in 34.796 s. The history does not identify
the cause of the first failure. The workflow reused its plan.
The review decision accepted the retrieved evidence without a further
search round.

| Component | Elapsed time | Evidence |
| --- | ---: | --- |
| Retrieval, including the failed attempt | 64.860 s | Two attempts at one search step |
| Model responses | 7.588 s | Three authenticated responses, 23,596 input and 1,300 output tokens |
| Remaining wall time | 2.234 s | Includes retry backoff, orchestration, approval, storage and observation |
| Total | 74.682 s | From submitting the job to observing terminal status |

The three model calls took 0.896 s, 3.112 s and 3.580 s. No model step
repeated. The provider returned usage counts without a billed amount.
The search retry added a tool attempt and incurred no additional model call.

The [published review](measurements/literature_summary/example_summary.md)
cites three papers. The retrieval log identifies two PDF excerpts and
one abstract. Only the abstract was available for `2504.01346v4`. The
agent considered all three sources relevant. The API reported success
0.567 s after approval. Temporal returned the same outcome, and the
receiver contained one registration under `job-c095274e6ada4c2a8bcd65928af02b41`.

The runner compared the saved file and the published copy to the approved
draft. Offline checks recompute its SHA-256 digest and verify citation IDs
and source URLs. This establishes which text was delivered. Three sources,
partial text and automated approval limit what this trial can say about
scientific accuracy or coverage.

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
| Transient publication failure, S1 | One failed attempt and one success. Completion took 5.096 s against 4.037 s for S0. | The retry added one physical call and 1.059 s to observed completion. |
| Exhausted search, S2 | The search would fail five times. The recorded cap stopped it after two attempts. | The terminal error named search and reported exhausted retries. No publication occurred. |
| Permanent review error, S3 | Review failed on its first attempt. | The workflow stopped without spending another attempt on a permanent failure. |
| Lost acknowledgment, S4 | The first call committed the publication and then returned an error. The second returned the stored registration. Total time was 4.498 s. | One extra call, zero duplicate logical side effects. The receiver rejects conflicting text for an existing key. |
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
  offline read is part of the 6.69 s kill-to-ready interval. A live query
  observed the same pending approval 4.19 s after readiness. The next step
  began at 4.35 s, following approval. No step was repeated.
- **S6, in-flight planning.** Attempt one started without a recorded
  finish. Attempt two began 3.31 s after readiness. No subsequent step
  repeated. Compared with an uninterrupted long job, the observed
  end-to-end difference was 11.199 s.
- **S8, between planning and search.** The worker died during a durable
  five-second pause. Search started automatically 11.01 s after readiness.
  The log contains one planning attempt and one search attempt. The
  control retained the same pause, and the difference was 10.119 s.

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
| E7 | Publication was in flight at the deadline, 2.000 s into the race. The terminal timestamp was 5.955 s. | Publication succeeded once despite the intervening deadline and cancellation request. |
| E8 | The first decision and cancellation requests started at 4 ms and 3 ms. The deadline was at 49 ms. The terminal transition followed at 79 ms. | The job timed out without publishing. Both later mutation attempts left the result unchanged. |

Each race recorded exactly one terminal transition. In E8 the API reported
`approved` and `cancel_requested`. The client start times do not establish
when the workflow observed either Signal. Cancellation takes precedence
if both conditions are visible at the same normal boundary. A deadline
can take effect first. The three trials show possible orderings.
They do not estimate the probability of each outcome.

### How quickly does work stop?

The 30 approval jobs and 30 cancellation jobs were independent. Server
latency starts when the HTTP handler timestamps the event. Approval
reached the recorded `RUNNING` state within 70 ms at p95. The scheduler
can still require a resumed job to wait for a slot. The client series
includes E1, bringing its approval count to 31, and includes HTTP response
and polling time.

The driver waited for an actual Activity start before cancelling each
job. The collector matched starts and finishes by job ID, workflow run,
Activity ID and attempt. All 30 jobs went from `RUNNING` to `CANCELLED`.
With a 400 ms simulated step, the last Activity finished at most 399 ms
after HTTP receipt. In every sample the final step ended before the
recorded terminal transition. Subtracting timestamps within each job
gives a median delay of 27 ms from step finish to status recording.

An in-flight operation and its retry policy can finish before the workflow
checks cancellation again. A late draft cannot trigger a new step beyond
that check. A saved file may remain if publication never starts. This test
service leaves a committed publication in place without compensation.

## Scheduling and overload

### Input and measurement boundaries

The primary [load generator](../experiments/run_load.py) offered the same
ordered stream to FIFO and round robin for each of seeds 1, 2 and 3. The
first policy alternated across seeds. The validator regenerates the
schedules and checks the stream hash, job classes, tenants, keys and planned
offsets. Actual request timing can still vary. The client allows 64 requests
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

### Which runs qualified

The [validator](../experiments/validate_results.py) requires a sampled
queue peak during the scheduled burst above the steady peak, a complete
drain and at least 20 waits per tenant and class. We used the first
complete pair for each seed. Both policies were rerun together whenever
one failed the phase check. The decision used queue observations alone.

| Seed 3 pair | FIFO gap spanning the burst | First queue observation after the gap | FIFO p95, n=200 | Round robin p95, n=200 |
| --- | --- | ---: | ---: | ---: |
| [First](measurements/sampling_gap/pair_1/load_results.json) | 40.04–53.00 s | 132 | 57.65 s | 72.51 s |
| [Second](measurements/sampling_gap/pair_2/load_results.json) | 39.98–56.36 s | 131 | 60.37 s | 65.26 s |

In both [excluded pairs](measurements/sampling_gap/README.md) all jobs
completed. The FIFO samples missed the
growth within the 40–52.8 s window. A zero recorded burst peak in these
files reflects the lack of observations of that growth. It cannot be
read as evidence of an empty queue throughout the burst. The two pairs
remain available with their job records and snapshots.

We restarted the isolated test server before the third pair. The workload
hash and limits were unchanged. Server warm-up and sampling gaps remain
possible sources of variation. The primary table contains six runs, with
each seed weighted equally.

### Results and sensitivity to sampling

In all six selected runs the steady queue peaked at zero or one. At
12.5 scheduled jobs per second, the burst exceeded measured full-run
throughput of 1.53–1.74 jobs per second. Every queue grew during the
burst. Peak observations came 53.37–59.28 s after the start, after
scheduled submissions ended. Pending admissions and delays in observing
the scheduler can both contribute. The time from the end of the arrival
stream to confirmed drain ranged from 63.86 to 79.10 s.

All 1,200 primary jobs succeeded. No sampled state exceeded a concurrency
limit. There were 6,850 samples across the six runs. The largest interval
between successive samples was 14.74 s, so sample maxima are lower bounds
on actual peaks. Polling alone cannot exclude short-lived violations.
The scheduler also enforces slot limits at dispatch, and the integration
suite exercises global and tenant caps.

| Change under round robin | Short jobs | Long jobs | Matched comparisons |
| --- | ---: | ---: | --- |
| Alice | +8.27 s | +9.73 s | Higher p95 in all six |
| Bob | −28.56 s | −28.88 s | Lower p95 in all six |
| Carol | −27.86 s | −27.84 s | Lower p95 in all six |

These differences use the displayed mean p95 values in the tenant table.
The same direction held for each seed separately. Alice submitted 60% of
the jobs and consumed 59.8–60.0% of timed work over the full batches.
Rotating between eligible tenants gave Bob and Carol earlier access to
slots. Their jobs no longer had to wait behind the entire eligible FIFO
backlog. With three seeds the estimates are descriptive.

As a sensitivity check, substituting the first or second excluded pair
for seed 3 changes the reduction for Bob and Carol to 46.6% or 49.2%.
Alice's increase becomes 18.8% or 12.0%. The mean overall p95 still rises
in both alternatives, by 13.7% or 8.3%. This check uses complete job
timestamps from the excluded runs. Their missing queue observations are
never filled in.

The scheduler has one priority level and does not preempt a segment.
A short job may wait behind long jobs within its own tenant or until an
active segment yields. Round robin offers turns to eligible tenants.
It cannot guarantee a fixed wait for a particular short job. Introducing
short-job priority would require a mechanism such as aging to keep long
jobs from being displaced indefinitely.

### Additional pressure tests

The 13 runs included in the tables account for 1,960 requests, 1,929
successful jobs with one publication apiece, 31 rejections and no expired
jobs. The four excluded runs add 800 successful jobs. The full collection
therefore covers 2,760 load submissions across 17 runs.

The [admission trial](measurements/literature_summary/rejection_results.json)
offered 40 short requests at 50 ms intervals. With room for four unfinished
jobs, the scheduler admitted nine over time as earlier work finished.
Each succeeded with one registration. The 31 rejected requests returned
HTTP 429 and generated no agent attempts or publications. The p95 response
time across all 40 creation requests was 6.421 s. The p95 initial wait for
the nine accepted jobs was 0.290 s. Admission can move a substantial wait
to the HTTP interface even when the sampled queue is empty.

In the [single-burst trial](measurements/literature_summary/contention_results.json)
all 120 arrivals had the same planned offset. Two global slots and one
slot per tenant limited parallel work. Both policies served all three
tenants. Round robin had a lower p95 initial wait in this pair. Only
64 submissions could be in flight, so the p95 delay in starting an HTTP
request was 1.784 s for FIFO and 3.145 s for round robin. The trial
measures the combined effect of client pacing and server behavior.

The two flow trials offered 120 jobs at 10 per second, with four global
slots, up to two per tenant and room for 200 unfinished jobs. For each
run the driver recorded cumulative work at the last sample with a full
set of slots and a backlog.

- In the [balanced mix](measurements/literature_summary/sustained_results.json),
  all three tenants submitted 40 jobs. Each received between 32.7% and
  33.8% of the work at the observation point. Both policies made progress
  across all tenants.
- In the [imbalanced mix](measurements/literature_summary/sustained_fairness_results.json),
  Alice submitted 72 jobs, Bob 24 and Carol 24. Bob and Carol together
  received 48.1% of measured work under FIFO and 64.4% under round robin
  at the observation point. Once the batches drained, their combined
  shares converged to 36.3% and 36.2%. Service order changed the time
  at which they made progress.

The aggregate p95 wait rose from 48.81 s to 55.03 s in that imbalanced
pair. This is the cost of earlier service for smaller tenants in this
trial. Cumulative shares are measured at different times in each run
and depend on the class mix. One finite batch per policy cannot prove
that a tenant will always progress under unbounded arrivals.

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
   remain separate.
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
