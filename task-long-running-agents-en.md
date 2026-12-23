# Long-Running Agent Tasks and an Event-Driven Harness

## Objective

You will build an agent execution environment that manages long-running tasks, recovers from failures, responds to external events, and controls workload.

> **Implementation:** The [FastAPI service](src/api/server.py) registers jobs in [SQLite](src/storage/registry.py) and signals the [Temporal scheduler](src/orchestration/scheduler.py). The [experiment drivers](experiments/) exercise worker recovery, event delivery and overload.

In this assignment, a **harness** is the infrastructure layer around an agent: state persistence, step execution, event delivery, retries, cancellation, scheduling, and observability. LLM response quality is not the primary focus of assessment.

> **Implementation:** `SchedulerWorkflow` admits jobs and assigns slots. `ResearchJobWorkflow` coordinates steps, approval and cancellation. Temporal records Activity results and applies retry policies. `JobRegistry` stores request keys, pending deliveries, status and publications. [Metrics and logs](src/metrics.py) track attempts and outcomes.

## Technology Selection

You must choose **one** implementation option. System behavior requirements and acceptance criteria are the same for all options. You do not need to compare multiple stacks.

> **Implementation:** Temporal provides durable waits and recovery by replay. See [Architecture and guarantees](README.md#architecture-and-guarantees).

| Option | Possible implementation | What you must consider |
| --- | --- | --- |
| **FastStream** | FastStream, a message broker, and a persistent state store; for example, RabbitMQ and PostgreSQL. | You must explicitly implement state transitions, recovery, deduplication, timers, and consistency between state updates and event publication. You must configure message acknowledgments and bounded retries according to your chosen broker's semantics. |
| **Temporal** | Temporal Server, workers, Workflows, and Activities; an external result store if needed. | You must orchestrate the process in a Workflow and place LLM and tool calls in Activities. You can use external Signals or Updates, durable timers, and retry policies. You must ensure Workflow determinism and idempotent Activity side effects. |
| **Your choice** | Another workflow engine, a task queue, or a custom event-driven runtime. | You must justify your choice and explain how you provide durable state, redelivery, recovery, and workload control. |

> **Implementation (selected Temporal row):** The [job workflow](src/orchestration/job.py) handles Signals in `submit_event` and uses timed waits in `_await_approval`. [Activities](src/orchestration/activities.py) run search, model calls and storage operations under the [retry policy](src/orchestration/execution.py). The [scheduler input](src/orchestration/client.py) records scheduling limits and `WorkflowConfig`. Both workflows carry their state across Continue-As-New.

You can use FastStream as the foundation for broker interaction, but it is not a ready-made replacement for a durable workflow engine. You must separately design state persistence and process resumption. For any stack, you must pin dependency versions and document message delivery settings.

> **Implementation:** [requirements.txt](requirements.txt) pins the packages installed in the image. [pyproject.toml](pyproject.toml) lists direct runtime dependencies. [Dockerfile](Dockerfile) and [Compose](docker-compose.yml) pin the Python and Temporal images. The [delivery rules](README.md#architecture-and-guarantees) cover retries, acknowledgments and deduplication for the SQLite outbox.

## Application Scenario

You must implement an agent that prepares a report from a collection of documents. You may choose another scenario with an equivalent lifecycle.

> **Implementation:** The [literature agent](src/agent/literature.py) prepares a Markdown review from arXiv abstracts and available PDF excerpts. The default configuration uses simulated papers and responses.

Your process can follow this sequence:

1. Accept a job and register its identifier.

   > **Implementation:** `POST /jobs` calls `_admit` in [server.py](src/api/server.py). For a new key, `_new_spec` builds a `JobSpec` and `JobRegistry.create_or_get` commits the job and pending submission before `TemporalClient.submit_job` signals the scheduler.

2. Retrieve documents through a tool and extract the required information.

   > **Implementation:** `Activities.search_step` calls the configured [search tool](src/agent/search.py). `SearchTool` simulates retrieval. `ArxivSearchTool` merges results across queries, limits the number of papers per round and extracts bounded PDF text when available.

3. Generate a draft report using an LLM.

   > **Implementation:** `Activities.literature_step` calls [literature.execute](src/agent/literature.py). In live mode, `OpenAILLM` plans the query, assesses papers and drafts the review from relevant evidence. `outline_summary` returns a fixed outline without a model call. `MockLLM` selects the simulated path.

4. Request human approval or wait for an external event when necessary.

   > **Implementation:** `ResearchJobWorkflow._await_approval` creates a correlated request with `_ensure_pending_approval` and waits in `WAITING_EVENT` for a decision, cancellation or expiry.

5. Save the final report and register its publication in a test service.

   > **Implementation:** After approval and a slot grant, `_main` runs `save_report_step` and `publish_step`. [ReportStore](src/agent/publication.py) replaces the Markdown file atomically and `PublicationService` registers it through `JobRegistry.publish`.

You must include at least one step at which the agent chooses its next action: calling a tool, requesting approval, or completing the task. You must bound the number of steps and resource consumption.

> **Implementation:** `_review_papers` returns `search_more` with follow-up queries or `summarize`. `_literature_main` merges papers by ID and reassesses the full set. It caps follow-ups at `min(review_search_max_rounds, max_loop_iterations - 1)` and limits queries per round. [Step and deadline limits](README.md#resource-control-and-fairness) and [provider and retry limits](README.md#application-limits) bound the remaining work.

You must demonstrate at least one run with a real LLM, either local or available through an API. For load experiments and reproducible failure scenarios, you may use deterministic LLM and tool simulators with configurable delays and errors. You must report real-model and simulated results separately.

> **Implementation:** [run_real_llm.py](experiments/run_real_llm.py) uses arXiv and DeepSeek, checks authenticated responses and token counts, approves automatically and verifies one publication matching the draft and saved file. The [live results](report/measurements/literature_summary/real_llm_results.json) and [published review](report/measurements/literature_summary/example_summary.md) are separate from the simulated recovery, event and load results.

## General Requirements

- You must assign each job a `job_id`, a user identifier `tenant_id`, a creation time, and a deadline. You must set priorities and limits explicitly or through documented defaults.

  > **Implementation:** [CreateJobRequest](src/api/schemas.py) validates the tenant, deadline options and priority (only `0`). `_new_spec` assigns the job ID and timestamps in [JobSpec](src/models.py). Scheduler input records the policy and capacity separately from the step and retry limits in `WorkflowConfig`.

- You must ensure that job state and completed step results survive worker restarts.

  > **Implementation:** Temporal reconstructs workflow state by replaying history, including completed Activity results. `_snapshot_obj` and `_restore_snapshot` transfer job state across Continue-As-New. [S5, S6 and S8](report/REPORT.md#recovery-and-idempotency) cover worker loss at different stages.

- You must include a unique `event_id`, `job_id`, event type, and payload in each event, and describe the format and processing rules in your README.

  > **Implementation:** `_register_and_deliver` combines the URL's job ID and [EventRequest](src/api/schemas.py) into an `ExternalEvent`. `JobRegistry.register_event` binds each event ID to one job, type and payload. See [event format and processing](README.md#sending-an-event).

- You must prevent a repeated creation request with the same idempotency key from creating a second logical job.

  > **Implementation:** `JobRegistry.create_or_get` enforces a unique key in a SQLite transaction. `_admit` uses `_payload_matches` to reuse the original job or raise HTTP 409 for conflicting input. [Admission tests](tests/integration/test_admission.py) cover sequential and concurrent retries.

- You must expose operations for job creation, status retrieval, external event submission, and cancellation. You may use an HTTP API or a CLI; a graphical interface is not required.

  > **Implementation:** [FastAPI](src/api/server.py) exposes `POST /jobs`, `GET /jobs/{job_id}`, `POST /jobs/{job_id}/events` and `POST /jobs/{job_id}/cancel`. See the [API reference](README.md#api) and [CLI example](README.md#terminal-client).

- You must provide logs that correlate the job, step, attempt, and event. You must not commit secrets or API keys to the repository.

  > **Implementation:** `Activities._attempt` logs the job, tenant, run, Activity ID, step and attempt before execution. A worker kill can leave a start without a finish. Event records include job and event IDs. [.gitignore](.gitignore) and [.dockerignore](.dockerignore) exclude `.env`. Compose passes the key at runtime.

## Part 1. An Agent That Survives a Restart

### Assignment

You must implement multi-step processing with persisted progress, bounded retries, and idempotent side effects.

> **Implementation:** Temporal replays completed steps and retries failed Activities under `run_activity`. The [publication receiver](src/storage/registry.py) enforces one immutable registration per job ID.

1. You must divide the process into steps and define which results are persisted between them.

   > **Implementation:** `_literature_main` retains queries, retrieved papers, relevance notes, the outline and draft. `_main` handles the decision, saved path and publication ID. [JobSnapshot](src/models.py) carries intermediate state into the next run. See [Workflow](README.md#workflow).

2. You must configure timeouts, the maximum number of attempts, and delays between retries. You must distinguish transient errors from permanent errors.

   > **Implementation:** [run_activity](src/orchestration/execution.py) sets start-to-close and heartbeat timeouts and a bounded exponential backoff. Defaults allow three attempts. [classify_http_error](src/agent/transport.py) treats transport errors, HTTP 408, 429 and 5xx as transient. Other 4xx responses are permanent. [Provider tests](tests/unit/test_providers.py) cover the classification.

3. You must implement a test external operation with an observable side effect, such as registering a report publication. You must ensure that the receiving service supports an idempotency key or an equivalent deduplication mechanism.

   > **Implementation:** `publish_step` passes the job ID as `publication_id`. `JobRegistry.publish` returns the original timestamp on identical retries and rejects conflicting content. [Registry tests](tests/unit/test_registry.py) cover concurrent writes and restart.

4. You must handle the case in which an operation has completed but its completion acknowledgment is lost.

   > **Implementation:** S4 enables `SIMULATE_LOST_ACK` when constructing `PublicationService`. Its `publish` method raises `TransientError` after the first commit. The retry finds the existing row.

5. You must demonstrate that a job resumes automatically after the worker recovers, without manually changing the job's state.

   > **Implementation:** [S8](experiments/run_failures.py) observes search starting on the replacement worker before the driver sends any Signal. S6 retries interrupted planning. S5 restores the pending decision and still requires normal approval.

### Required Experiments

You must reproduce the following scenarios and verify the expected behavior:

| Scenario | Expected behavior | Implementation and verification |
| --- | --- | --- |
| The worker is terminated between two steps. | Processing resumes after restart; steps with durably persisted results are not executed again. | S8 interrupts the timer between planning and search. The [attempt records](report/measurements/literature_summary/controls_results.json) show one planning attempt and one automatic search. S5 separately covers the approval wait. |
| The worker is terminated during an LLM or tool call. | After a timeout or detection of worker loss, the step resumes according to the retry policy. You must account for an uncertain external call outcome in your report. | S6 kills the worker during simulated `plan_search`. The log shows a second attempt after restart. The [recovery analysis](report/REPORT.md#recovery-and-idempotency) explains why a real provider could charge twice. |
| An external side effect has occurred, but no acknowledgment is received. | A retry does not create a duplicate logical publication. | S4 recorded two publication attempts, one registration and `SUCCEEDED`. The [registry tests](tests/unit/test_registry.py) check receiver idempotency. |
| A transient error occurs repeatedly. | Bounded retries with delays are applied; once attempts are exhausted, the job reaches a terminal status with a clear explanation. | S2 configured five transient search failures. The two-attempt cap stopped search with `FAILED` and an exhaustion error. S1 recovered on retry. S3 stopped after one permanent review error. |

You do not need to guarantee a single physical LLM call when a response is lost. You must distinguish repeated computation from duplicate side effects and explicitly describe the guarantees you achieved. Any exactly-once claim must be limited to the operations and system boundaries for which you have demonstrated that guarantee.

> **Implementation:** `report_gen.summarize_attempts` separates physical attempts, logical steps and retries in the restart scenarios. `count_publications` measures committed registrations independently. The [recovery analysis](report/REPORT.md#recovery-and-idempotency) limits the guarantee to the local receiver.

### Metrics

You must measure:

- Time from restored worker availability to resumed processing.

  > **Implementation:** [ActivityLog.recovery](experiments/scenarios.py) compares the worker readiness timestamp with the first subsequent agent Activity start, the observed approval wait and terminal status. In S5 the first new step follows approval.

- Job completion time with and without a failure.

  > **Implementation:** `_measure` in [run_failures.py](experiments/run_failures.py) measures time from job creation to its terminal transition. `report_gen.recovery_tables` pairs S5, S6 and S8 with the same S0 control in each of [four blocks](report/measurements/literature_summary/controls_results.json).

- Number of repeated LLM and tool calls.

  > **Implementation:** `ActivityLog.attempts` reads `correlated.log`. `report_gen.summarize_attempts` counts each attempt numbered above one as extra work. A follow-up search begins at attempt one.

- Number of duplicate logical side effects.

  > **Implementation:** `ScenarioRun.publications` calls `count_publications` in [registry.py](src/storage/registry.py). S4 recorded zero duplicate registrations after the lost acknowledgment.

- Additional tokens consumed or calls made because of recovery; monetary cost if pricing is known.

  > **Implementation:** Each S6 run adds one simulated call and consumes no paid tokens. In the separate live run, `call_statistics` aggregated `llm_stats.jsonl`. The [provider results](report/measurements/literature_summary/real_llm_results.json) report token usage without a billed amount.

## Part 2. An Event-Driven Job Lifecycle

### Assignment

You must add external event waiting, deadlines, and cancellation. You must ensure that waiting survives restarts and does not occupy an execution slot for an LLM or tool call.

> **Implementation:** `_await_approval` uses a timed `workflow.wait_condition`. `job_waiting` frees capacity under both the global and tenant limits. After approval, `job_resumed` requests capacity again. E6 restarts the worker after the slot is free.

You can use the following states: `QUEUED`, `RUNNING`, `WAITING_EVENT`, `SUCCEEDED`, `FAILED`, `CANCELLED`, and `TIMED_OUT`. You may use a different state model if you explicitly describe its transitions and terminal states.

> **Implementation:** [JobState](src/models.py) defines the seven lifecycle states. `REJECTED` is a separate admission outcome. See [States, deadlines and cancellation](README.md#states-deadlines-and-cancellation).

You must implement:

- Draft approval or rejection through an external interface.

  > **Implementation:** `POST /jobs/{job_id}/events` accepts `approve` or `reject` for a pending draft. `_decide` records the first valid decision. Approval requests a slot. Rejection ends the job in `FAILED` with an explicit reason.

- Correlation of a response with a specific approval request, for example through an `approval_id`.

  > **Implementation:** `_ensure_pending_approval` creates `<job_id>:approval:1`. Status exposes `pending_approval_id` and `_decide` checks the supplied ID. The [unit test](tests/unit/test_job.py) checks repeated creation. E6 compares IDs before and after restart.

- Event deduplication and handling of events received in an inappropriate state.

  > **Implementation:** `JobRegistry.register_event` binds each ID to its original envelope and preserves approval eligibility at receipt. `submit_event` in the job workflow checks the bounded `event_results` cache. `JobSnapshot.seen_events` preserves its key order across rollover. [Event tests](tests/integration/test_events.py) cover conflicting IDs, concurrent retries and premature decisions.

- Deadline enforcement, including time spent in the queue and waiting for approval.

  > **Implementation:** `_new_spec` sets one absolute deadline. `_next_queued_deadline` and `_expire_queued` cover initial queueing. The job checks the same deadline at step boundaries and uses the remaining time for approval and slot reacquisition.

- Job cancellation while queued, running, or waiting for an event.

  > **Implementation:** `cancel_job` creates a cancellation event. `_deliver` signals `cancel_queued` on the scheduler and tries to signal the job workflow. [Scheduler tests](tests/integration/test_scheduler.py) cover queued jobs. [Job tests](tests/integration/test_jobs.py) cover running and waiting jobs.

- A rule for resolving races between approval, cancellation, deadline expiry, and step completion.

  > **Implementation:** Temporal history orders Signals, timers and results. At a step boundary, `_check_boundary` checks cancellation before expiry. An in-flight publication that succeeds ends the job in `SUCCEEDED`. [Race tests](tests/integration/test_races.py) check terminal state and publication consistency.

### Required Experiments

You must reproduce the following scenarios:

1. Approval arrives on time: the job continues.

   > **Implementation:** E1 in [run_events.py](experiments/run_events.py) recorded `SUCCEEDED` and one publication. `test_approve_succeeds` checks success and the publication ID.

2. Approval does not arrive: the job times out at its deadline.

   > **Implementation:** E2 and `test_deadline_without_approval` exercise expiry during the approval wait. The recorded outcome was `TIMED_OUT` with no publication.

3. The same event is delivered more than once: no duplicate transition or publication occurs.

   > **Implementation:** E3 recorded two deliveries of one ID, one event row, one decision and one publication. `test_duplicate_approval_event_single_publication` checks deduplication and a single terminal transition.

4. Approval arrives after cancellation or timeout: the terminal state does not change.

   > **Implementation:** E4 and `test_approval_after_cancel_terminal_immutable` cover approval after cancellation. `test_approval_after_timeout_cannot_publish` covers approval after expiry.

5. Approval, cancellation, and step completion occur almost simultaneously: the outcome follows your documented race-resolution rule.

   > **Implementation:** E5 releases a blocked publication alongside a second approval request and cancellation. E7 crosses the deadline during publication. E8 races the first decision and cancellation near expiry. See [recorded orderings](report/REPORT.md#which-event-wins).

6. The worker restarts while waiting: the wait state, deadline, and correlation are preserved.

   > **Implementation:** E6 compares the deadline and approval ID across a worker restart in `WAITING_EVENT`. Both matched. Approval then produced one publication.

You do not need to interrupt an external call immediately when cancellation is requested. You must describe the cancellation boundaries: when new steps stop being launched, what happens to a late result, and whether completed actions require compensation.

> **Implementation:** [Cancellation boundaries](README.md#states-deadlines-and-cancellation) allow an Activity and its retries to finish. Cancellation can prevent the next step, leaving a saved file without publication. A successful publication remains committed without compensation.

### Metrics

You must measure:

- Latency between event receipt and the corresponding state transition: p50 and p95.

  > **Implementation:** `_server_latencies` in [run_events.py](experiments/run_events.py) matches HTTP receipt to logged transitions for 30 approvals and 30 cancellations. `_latency_block` computes counts, p50, p95 and maxima. The client approval series also includes E1.

- Number of duplicate and late events handled.

  > **Implementation:** `JobRegistry.count_redeliveries` counts deliveries beyond the first per event ID. `metrics.event_metrics` groups API outcomes into duplicates, late decisions and deliveries after closure. In E3 the API filtered the duplicate before it reached the workflow.

- Number of invalid state transitions and changes to terminal states.

  > **Implementation:** `_transition_metrics` in [run_events.py](experiments/run_events.py) checks the transition sequence for each job against allowed state changes and the final registry status. The [event results](report/measurements/literature_summary/events_results.json) distinguish invalid transitions and terminal mutations from rejected event attempts.

- Time until processing actually stops after cancellation.

  > **Implementation:** `_server_latencies` pairs Activity starts and finishes by job, run, Activity ID and attempt. It measures HTTP receipt to last step finish separately from receipt to the recorded `CANCELLED` transition. See [cancellation timing](report/REPORT.md#how-quickly-does-work-stop).

## Part 3. Backpressure and Fair Scheduling

### Assignment

You must add support for jobs of different durations from multiple users. You must control overload and prevent one user's jobs from being indefinitely displaced by other users' work.

> **Implementation:** `JobClass` labels short and long jobs. `JobSpec.tenant_id` identifies each tenant. [SchedulerWorkflow](src/orchestration/scheduler.py) applies both policies to the same pending jobs and approved continuations.

1. You must limit both the total number of concurrently executing steps and concurrency per user.

   > **Implementation:** `_pick_next` checks `len(self.running)` and `running_per_user` against the global and tenant caps. `_dispatch` reserves slots and `_decrement` releases them. See [dispatch tests](tests/unit/test_dispatch.py) and [scheduler integration tests](tests/integration/test_scheduler.py).

2. You must set a queue limit or implement another mechanism to bound accepted work. When the limit is exceeded, you must reject or defer admission with an explicitly observable outcome.

   > **Implementation:** `SchedulerWorkflow.submit` checks `len(self.job_specs)` through `_active_total`. Waiting jobs and jobs awaiting a final scheduler status write count toward admission. At the limit, `_reject` records `REJECTED` and the API returns HTTP 429 for the new request.

3. You must implement a fair scheduling policy, such as round-robin across users or weighted fair scheduling. If you use priorities, you must provide protection against starvation, for example through aging.

   > **Implementation:** `_pick_next` rotates among eligible tenants and chooses the oldest job within each tenant. Approved jobs retain their admission age. All jobs have priority `0`. [Dispatch tests](tests/unit/test_dispatch.py) cover competition between new and resumed work.

4. You must compare your policy with a shared FIFO queue using the same resources and the same incoming job stream.

   > **Implementation:** FIFO takes the oldest eligible job globally. `run_comparison` reuses each seed with identical caps and alternates the first policy. [Load records](report/measurements/literature_summary/load_results.json) contain the planned stream hashes and actual timings.

5. You must ensure that jobs waiting only for external approval do not occupy execution slots.

   > **Implementation:** `job_waiting` releases capacity. `job_resumed` adds an approved job to `resume_pending`. While it waits for a new slot, `/load` counts it as queued. See [scheduler tests](tests/unit/test_scheduler.py).

You may schedule at step boundaries without forcibly interrupting a running step. In your report, you must explain the resulting limitations on waiting time for short jobs.

> **Implementation:** A job holds its slot across consecutive steps until it waits for approval or finishes. [Resource control](README.md#resource-control-and-fairness) describes slot allocation. The [scheduling analysis](report/REPORT.md#who-benefits-from-round-robin) explains how long jobs and tenant caps delay short jobs.

### Load Experiment

You must use at least three users and two job classes. For example, you can simulate short steps lasting approximately 1 second and long steps lasting approximately 10 seconds.

> **Implementation:** [gen_workload](experiments/run_load.py) shuffles short and long jobs for Alice, Bob and Carol. `ResearchJobWorkflow._delay` selects the configured delay. The main comparison used 30 ms and 250 ms per simulated step.

You must run three phases: steady load below processing capacity, a burst above capacity, and recovery after the burst. You must configure one user to submit substantially more jobs than the others.

> **Implementation:** Each run offered 40 jobs at one per second, then 160 at 80 ms intervals. Alice submitted 120 jobs, Bob and Carol 40 each. `run_once` sampled the scheduler until the backlog drained. See [Workload](report/REPORT.md#workload).

For each policy, you must perform at least three runs with identical parameters and recorded random seeds. You must choose a workload large enough to collect sufficient completed jobs for each class and user to calculate distributions. You must report the absolute number of observations alongside p95.

> **Implementation:** The [paired runs](README.md#fair-scheduling-and-fifo) used seeds 1, 2 and 3. Each run contributed 60 waits per class for Alice and 20 each for Bob and Carol. The [group table](report/REPORT.md#scheduling-under-a-burst) sums counts across seeds and averages per-run percentiles.

### Metrics

You must collect and explain the following metrics:

| Metric | What it shows | Implementation and reporting |
| --- | --- | --- |
| p50/p95 waiting time by user and job class | How scheduling affects different groups of jobs. | `compute_metrics` groups creation-to-first-start waits by tenant and class. `report_gen.load_tables` reports `n_wait` totals alongside mean per-run p50 and p95. |
| Maximum waiting time and age of the oldest queued job | Whether there are signs of starvation. | `compute_metrics` records `overall.max_wait` and per-group `wait_max`. `get_load` reports the oldest current queue interval, including approved jobs awaiting a slot. |
| Completed jobs per second | Processing throughput. | `compute_metrics` divides the number of timestamped completions by elapsed time from the first creation to the last completion among those jobs. |
| Queue length and active steps over time | How the system limits workload and recovers. | `run_once` checks caps at each `/load` sample and writes queue and occupied-slot counts to CSV. Slots can include retry waits. The [chart](report/queue.svg) marks sampling gaps. |
| Rejected jobs and jobs whose deadlines have expired | The cost of your chosen overload policy. | `run_once` counts HTTP 429 responses. `compute_metrics` counts `REJECTED` and `TIMED_OUT` records. The [admission trial](report/measurements/literature_summary/rejection_results.json) recorded 32 rejections in 40 requests. |
| Share of processed work by user | Whether resource allocation matches the configured quotas or weights. | `JobRegistry.record_work` accumulates Activity time. `compute_metrics` calculates full-run shares. For sustained load, `run_once` also reads cumulative totals at the last sample with all slots occupied and a backlog. |

Fair scheduling does not have to improve every metric. You must explain the trade-offs between throughput, latency, priorities, and user isolation.

> **Implementation:** The [scheduling analysis](report/REPORT.md#scheduling-and-overload) compares tenant and overall waits, throughput and slot utilization. [Additional trials](report/REPORT.md#additional-overload-experiments) measure rejection and work shares under overload. Waiting time under continuous arrivals remains unbounded by the scheduling policy.

## Deliverables

You must submit:

1. Source code with pinned dependencies and infrastructure configuration.

   > **Implementation:** [Source](src/), [pinned packages](requirements.txt), [Dockerfile](Dockerfile) and [Compose configuration](docker-compose.yml).

2. A README explaining your stack choice, component architecture, state model, and setup instructions.

   > **Implementation:** The README covers [QuickStart](README.md#quickstart), [architecture](README.md#architecture-and-guarantees) and [job states](README.md#states-deadlines-and-cancellation).

3. Commands or scripts to reproduce failures, duplicate event delivery, and load.

   > **Implementation:** [Reproduction commands](README.md#test-and-reproduce) cover recovery, events and load. A [separate live run](README.md#live-deepseek-review) requires a provider key.

4. Automated checks for key guarantees: idempotency, recovery, terminal states, cancellation, and concurrency limits.

   > **Implementation:** [Unit tests](tests/unit/) and [integration tests](tests/integration/) cover retry and delivery behavior, admission, scheduling, deadlines and terminal states. The [suite runner](tests/run_integration_suite.py) checks for workflows left on the isolated queue after teardown.

5. A report containing environment details, raw measurements, tables or charts, and an explanation of the results.

   > **Implementation:** The [report](report/REPORT.md) documents the environment and findings. [report_gen.py](experiments/report_gen.py) builds the marked tables and chart from [raw measurements](report/measurements/literature_summary/).

You must include everything in a Git repository. In your report, you must also answer:

> **Implementation:** The repository includes source, configuration, tests and measurements. Git ignores local runtime data and `.env`. See the [six design answers](report/REPORT.md#six-design-answers).

- Where is job state stored?

  > **Implementation/answer:** Temporal history reconstructs job progress. SQLite holds the API view, keys, outbox, timings and publications. `ReportStore` saves the approved Markdown file.

- What happens if a failure occurs between a state update and publication of the next event?

  > **Implementation/answer:** `create_or_get` and `register_event` commit pending sends with their records. `_recover_submissions` and `_relay_once` retry unresolved deliveries. After three failed `job_done` sends, `_notify_parent` defers completion through SQLite for the same relay.

- Which operations may be repeated, and how do you limit the consequences of retries?

  > **Implementation/answer:** Activity attempts can repeat within timeout and retry limits. An unconfirmed send can be retried under the same ID. Atomic file replacement and a unique publication ID protect the stored report and registration.

- How do you resolve races between cancellation, deadline expiry, and completion?

  > **Implementation/answer:** `_check_boundary` gives cancellation precedence when expiry is also visible. A successful publication already in flight wins. Closed jobs retain their result.

- What ensures fairness, and what happens during sustained overload?

  > **Implementation/answer:** Round robin rotates across eligible tenants under global and per-tenant caps. Excess submissions receive HTTP 429. The [flow trials](report/REPORT.md#additional-overload-experiments) compare progress while the queue is saturated.

- Which guarantees come from your chosen infrastructure, and which do you implement in application code?

  > **Implementation/answer:** Temporal provides history, replay, timers, task delivery and Activity retries. The application implements admission, fair dispatch, budgets, event correlation, cancellation rules, the outbox and idempotent side effects.

## Acceptance and Grading Criteria

| Area | Points | Criterion | Implementation evidence |
| --- | ---: | --- | --- |
| Recovery and idempotency | 30 | You reproduce failures, demonstrate job resumption, and ensure that redelivery does not duplicate a logical publication. | [Failure driver](experiments/run_failures.py), [recovery results](report/REPORT.md#recovery-and-idempotency) and [receiver tests](tests/unit/test_registry.py). |
| Event-driven lifecycle | 25 | You demonstrate external events, deadlines, cancellation, duplicate handling, and the documented race-resolution rules. | [Event driver](experiments/run_events.py), [race outcomes](report/REPORT.md#which-event-wins) and [outbox tests](tests/integration/test_outbox.py). |
| Backpressure and scheduling | 25 | You bound resource use and admission, implement a fair policy, and compare it with FIFO. | [Scheduler](src/orchestration/scheduler.py), [three matched pairs](report/REPORT.md#scheduling-under-a-burst) and [overload trials](report/REPORT.md#additional-overload-experiments). |
| Reproducibility and analysis | 20 | You provide working setup instructions, reproducible scenarios, and measurements that support your conclusions and stated limitations. | [Run instructions](README.md#test-and-reproduce), [environment](report/REPORT.md#environment-and-method), [data](report/measurements/literature_summary/) and [live review](report/REPORT.md#live-review-analysis). |
| **Total** | **100** | | |

## Useful Links

You may refer to the following documentation:

- [FastStream: message acknowledgments and broker-specific behavior](https://faststream.ag2.ai/latest/getting-started/acknowledgement/).
- [FastStream: RabbitMQ message acknowledgments](https://faststream.ag2.ai/latest/rabbit/ack/).
- [Temporal: Workflows and recovery through event history](https://docs.temporal.io/workflows).
- [Temporal: Workflow determinism](https://docs.temporal.io/workflow-definition).
- [Temporal: AI application examples](https://docs.temporal.io/ai/cookbook).
