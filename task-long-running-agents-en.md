# Long-Running Agent Tasks and an Event-Driven Harness

## Objective

You will build an agent execution environment that manages long-running tasks, recovers from failures, responds to external events, and controls workload.

> **Implementation:** The environment is implemented with Temporal in `src/orchestration/`, the HTTP/event layer in `src/api/server.py`, durable application state in `src/storage/registry.py`, and workload control in `SchedulerWorkflow`. Recovery, events, and load are reproduced by `experiments/run_failures.py`, `run_events.py`, and `run_load.py`.

In this assignment, a **harness** is the infrastructure layer around an agent: state persistence, step execution, event delivery, retries, cancellation, scheduling, and observability. LLM response quality is not the primary focus of assessment.

> **Implementation:** Temporal history persists execution state and completed Activity results. `JobRegistry` persists API idempotency, event delivery, publication, and status-projection data. `ResearchJobWorkflow` performs step execution/retries/cancellation, `SchedulerWorkflow` performs admission/scheduling, and `src/metrics.py` plus structured logs provide observability.

## Technology Selection

You must choose **one** implementation option. System behavior requirements and acceptance criteria are the same for all options. You do not need to compare multiple stacks.

> **Implementation:** The solution chooses the **Temporal** option. The choice and responsibility split are documented in `README.md` under “Architecture and guarantees.”

| Option | Possible implementation | What you must consider |
| --- | --- | --- |
| **FastStream** | FastStream, a message broker, and a persistent state store; for example, RabbitMQ and PostgreSQL. | You must explicitly implement state transitions, recovery, deduplication, timers, and consistency between state updates and event publication. You must configure message acknowledgments and bounded retries according to your chosen broker's semantics. |
| **Temporal** | Temporal Server, workers, Workflows, and Activities; an external result store if needed. | You must orchestrate the process in a Workflow and place LLM and tool calls in Activities. You can use external Signals or Updates, durable timers, and retry policies. You must ensure Workflow determinism and idempotent Activity side effects. |
| **Your choice** | Another workflow engine, a task queue, or a custom event-driven runtime. | You must justify your choice and explain how you provide durable state, redelivery, recovery, and workload control. |

> **Implementation (selected Temporal row):** `ResearchJobWorkflow` and `SchedulerWorkflow` in `src/orchestration/job.py` and `src/orchestration/scheduler.py` orchestrate jobs. LLM, search, report-save, publication, and status operations are Activities in `src/orchestration/activities.py`. `ResearchJobWorkflow.submit_event` receives Signals; `_await_approval` and `_remaining` use durable waits/timers; `src/orchestration/execution.py` defines retry behavior. Runtime settings are captured in durable `WorkflowConfig` input, and continue-as-new state is snapshotted/restored. `JobRegistry.publish` makes publication idempotent with a unique `publication_id`.

You can use FastStream as the foundation for broker interaction, but it is not a ready-made replacement for a durable workflow engine. You must separately design state persistence and process resumption. For any stack, you must pin dependency versions and document message delivery settings.

> **Implementation:** Exact Python dependency versions are pinned in `requirements.txt` and `pyproject.toml`; Python and Temporal image versions are pinned in `Dockerfile` and `docker-compose.yml`. At-least-once Signal delivery, the SQLite outbox, retries, confirmation, and deduplication are documented in `README.md` and implemented by `JobRegistry.register_event`, `src.api.server._relay_once`, and `ResearchJobWorkflow.submit_event`.

## Application Scenario

You must implement an agent that prepares a report from a collection of documents. You may choose another scenario with an equivalent lifecycle.

> **Implementation:** The agent prepares an arXiv related-work report. `src/agent/literature.py` implements planning, evidence review, outlining, and summary generation; `ArxivSearchTool` retrieves papers and bounded PDF text; the Markdown report is saved and published.

Your process can follow this sequence:

1. Accept a job and register its identifier.

   > **Implementation:** `POST /jobs` in `src/api/server.py:create_job` constructs a `JobSpec`, registers it through `JobRegistry.create_or_get`, and submits it to `SchedulerWorkflow`.

2. Retrieve documents through a tool and extract the required information.

   > **Implementation:** `search_step` invokes `SearchTool` or `ArxivSearchTool`. `ArxivSearchTool.search`, `_attach_pdf_text`, and `_extract_pdf_text` retrieve arXiv metadata and bounded PDF content.

3. Generate a draft report using an LLM.

   > **Implementation:** `literature_step` delegates to `src/agent/literature.py:execute`; planning, review, outline, and summary operations use `MockLLM` or `OpenAILLM`.

4. Request human approval or wait for an external event when necessary.

   > **Implementation:** `ResearchJobWorkflow._ensure_pending_approval` creates a correlated request, and `_await_approval` enters `WAITING_EVENT` until an approval, rejection, cancellation, or deadline is processed.

5. Save the final report and register its publication in a test service.

   > **Implementation:** After approval, `_main` invokes `save_report_step` and `publish_step`, backed by `ReportStore.save` and idempotent `PublicationService.publish`/`JobRegistry.publish`.

You must include at least one step at which the agent chooses its next action: calling a tool, requesting approval, or completing the task. You must bound the number of steps and resource consumption.

> **Implementation:** The LLM evidence-review operation in `src/agent/literature.py:execute` chooses whether to request a narrower follow-up search or proceed to outline/summary. `ResearchJobWorkflow._literature_main` follows that choice. `MAX_STEPS`, `max_loop_iterations`, review-round/query limits, deadlines, Activity attempts, retrieval/PDF limits, and LLM output-token caps bound resource use.

You must demonstrate at least one run with a real LLM, either local or available through an API. For load experiments and reproducible failure scenarios, you may use deterministic LLM and tool simulators with configurable delays and errors. You must report real-model and simulated results separately.

> **Implementation:** `experiments/run_real_llm.py` forces the DeepSeek adapter and live arXiv retrieval, records authenticated calls and tokens, and verifies that the approved draft matches both the saved file and the published copy. Evidence is stored separately in `real_llm_results.json` and `example_summary.md`. Failure/event/load experiments force deterministic adapters and produce separate JSON/CSV artifacts and report tables.

## General Requirements

- You must assign each job a `job_id`, a user identifier `tenant_id`, a creation time, and a deadline. You must set priorities and limits explicitly or through documented defaults.

  > **Implementation:** `JobSpec` in `src/models.py` contains these fields. `CreateJobRequest` and `src.api.server.create_job` validate/build them; `WorkflowConfig` captures limits. Priority is explicitly restricted to `0`; defaults are documented in `README.md` and `src/config.py`.

- You must ensure that job state and completed step results survive worker restarts.

  > **Implementation:** Temporal history stores Workflow state and completed Activity results. `ResearchJobWorkflow` keeps phase/intermediate results; `_snapshot_obj`/`_restore_snapshot` preserve them across continue-as-new. S5/S6/S8 in `experiments/run_failures.py` demonstrate recovery.

- You must include a unique `event_id`, `job_id`, event type, and payload in each event, and describe the format and processing rules in your README.

  > **Implementation:** `ExternalEvent` in `src/models.py` contains all four fields. `EventRequest`/`submit_event` construct it; `JobRegistry.register_event` enforces durable ID uniqueness/envelope consistency. `README.md` “API” and “Architecture and guarantees” document format and rules.

- You must prevent a repeated creation request with the same idempotency key from creating a second logical job.

  > **Implementation:** SQLite has a unique idempotency key, and `JobRegistry.create_or_get` is transactional. `src.api.server._payload_matches` returns the existing job for identical replay and HTTP 409 for changed payload. Sequential and concurrent integration tests cover both cases.

- You must expose operations for job creation, status retrieval, external event submission, and cancellation. You may use an HTTP API or a CLI; a graphical interface is not required.

  > **Implementation:** `src/api/server.py` exposes `POST /jobs`, `GET /jobs/{job_id}`, `POST /jobs/{job_id}/events`, and `POST /jobs/{job_id}/cancel`. `src/api/client.py` and `README.md` provide clients/examples.

- You must provide logs that correlate the job, step, attempt, and event. You must not commit secrets or API keys to the repository.

  > **Implementation:** `Activities._attempt` records each start and finish with the job, tenant, workflow run, Activity ID, step and attempt. Event logs carry the job and event IDs. Git and Docker exclude `.env`. Docker receives credentials at runtime.

## Part 1. An Agent That Survives a Restart

### Assignment

You must implement multi-step processing with persisted progress, bounded retries, and idempotent side effects.

> **Implementation:** `ResearchJobWorkflow` persists phases/results in Temporal, `run_activity` bounds retries, and `JobRegistry.publish` transactionally deduplicates the externally visible publication effect.

1. You must divide the process into steps and define which results are persisted between them.

   > **Implementation:** `ResearchJobWorkflow._literature_main` has plan, search, review, outline, and summary phases; `_main` adds approval, save, and publication. Results are Workflow fields and are copied by `_snapshot_obj` across continue-as-new. The pipeline is documented in `README.md` “Workflow.”

2. You must configure timeouts, the maximum number of attempts, and delays between retries. You must distinguish transient errors from permanent errors.

   > **Implementation:** `run_activity` applies start-to-close and heartbeat timeouts and configures three attempts by default with bounded exponential backoff. `TransientError`, `PermanentError`, and `classify_http_error` classify transport/408/429/5xx as transient and other 4xx as permanent. Unit tests cover this.

3. You must implement a test external operation with an observable side effect, such as registering a report publication. You must ensure that the receiving service supports an idempotency key or an equivalent deduplication mechanism.

   > **Implementation:** `publish_step` invokes `PublicationService.publish`; `JobRegistry.publish` inserts a unique job-derived publication ID and returns the existing record on retry. `count_publications` exposes the effect to tests/experiments.

4. You must handle the case in which an operation has completed but its completion acknowledgment is lost.

   > **Implementation:** `PublicationService.publish(simulate_lost_ack=True)` commits before raising `TransientError`. Temporal retries it; `JobRegistry.publish` returns the existing publication. Failure experiment S4 verifies one logical publication.

5. You must demonstrate that a job resumes automatically after the worker recovers, without manually changing the job's state.

   > **Implementation:** Temporal reschedules pending Activities when the worker returns. S5, S6, and S8 only kill/restart the worker, never mutate job state, and record worker-ready/resume timing and final success.

### Required Experiments

You must reproduce the following scenarios and verify the expected behavior:

| Scenario | Expected behavior | Implementation and verification |
| --- | --- | --- |
| The worker is terminated between two steps. | Processing resumes after restart; steps with durably persisted results are not executed again. | S5 and stricter S8 in `experiments/run_failures.py`; S8 kills after planning completes and before search is scheduled. Attempt logs verify completed work is not repeated. |
| The worker is terminated during an LLM or tool call. | After a timeout or detection of worker loss, the step resumes according to the retry policy. You must account for an uncertain external call outcome in your report. | S6 synchronizes with an active Activity, kills the worker, observes timeout/retry, and records one extra physical call. `report/REPORT.md` discusses uncertain outcomes. |
| An external side effect has occurred, but no acknowledgment is received. | A retry does not create a duplicate logical publication. | S4 enables lost-ack injection, ends `SUCCEEDED`, and asserts publication count equals one. |
| A transient error occurs repeatedly. | Bounded retries with delays are applied; once attempts are exhausted, the job reaches a terminal status with a clear explanation. | S2 injects repeated transient failures and checks `FAILED`, two configured attempts, and a clear error. S1 verifies recovery; S3 verifies no retry for a permanent error. |

You do not need to guarantee a single physical LLM call when a response is lost. You must distinguish repeated computation from duplicate side effects and explicitly describe the guarantees you achieved. Any exactly-once claim must be limited to the operations and system boundaries for which you have demonstrated that guarantee.

> **Implementation:** Failure artifacts and `metrics.summarize_attempts` report physical attempts, logical steps, and extra calls separately from `count_publications`. `README.md` allows repeated LLM/tool computation and limits exactly-once language to the logical publication.

### Metrics

You must measure:

- Time from restored worker availability to resumed processing.

  > **Implementation:** `ActivityLog.recovery` in `experiments/run_failures.py` measures worker startup and the time from readiness to the next Activity, approval wait and completion.

- Job completion time with and without a failure.

  > **Implementation:** Baseline S0 and failure scenarios store timing in `failures_results.json`; `report_gen.failures_table` generates the comparison.

- Number of repeated LLM and tool calls.

  > **Implementation:** `ActivityLog.attempts` reads correlated starts. `metrics.summarize_attempts` counts a follow-up search as a new logical step and an attempt above one as a retry.

- Number of duplicate logical side effects.

  > **Implementation:** `registry.count_publications` counts registrations per job. Scenario S4 records two publication attempts and one committed registration after a lost acknowledgment.

- Additional tokens consumed or calls made because of recovery; monetary cost if pricing is known.

  > **Implementation:** Simulated recovery reports extra calls and incurs no tokens. The real adapter records prompt/completion tokens in `llm_stats.jsonl`, aggregated by `run_real_llm.py`. The report explains why currency cost is not asserted without an applicable price.

## Part 2. An Event-Driven Job Lifecycle

### Assignment

You must add external event waiting, deadlines, and cancellation. You must ensure that waiting survives restarts and does not occupy an execution slot for an LLM or tool call.

> **Implementation:** `_await_approval` uses durable `workflow.wait_condition`. `SchedulerWorkflow.job_waiting` releases global/user counters; `job_resumed` queues continuation to reacquire capacity. E6 restarts the worker during this wait.

You can use the following states: `QUEUED`, `RUNNING`, `WAITING_EVENT`, `SUCCEEDED`, `FAILED`, `CANCELLED`, and `TIMED_OUT`. You may use a different state model if you explicitly describe its transitions and terminal states.

> **Implementation:** `JobState` in `src/models.py` defines these states; `REJECTED` is separate admission status. Transitions and terminal states are documented in `README.md`.

You must implement:

- Draft approval or rejection through an external interface.

  > **Implementation:** `POST /jobs/{job_id}/events` accepts approval events with `approve|reject`; `ResearchJobWorkflow.submit_event` fixes the first valid decision and `_await_approval` resumes or fails the job.

- Correlation of a response with a specific approval request, for example through an `approval_id`.

  > **Implementation:** `_ensure_pending_approval` creates stable `<job_id>:approval:1`; event handling compares `payload.approval_id`, and status exposes `pending_approval_id`. A unit test covers recovery/rollover stability.

- Event deduplication and handling of events received in an inappropriate state.

  > **Implementation:** `JobRegistry.register_event` provides durable global dedup/conflict handling; Workflow `seen_events/event_results` handle in-flight redelivery. Submission records whether approval was valid at receipt, so premature delivery cannot become valid later. Integration tests cover duplicate, concurrent, cross-job, premature, and terminal events.

- Deadline enforcement, including time spent in the queue and waiting for approval.

  > **Implementation:** Creation stores absolute `deadline_iso`. `SchedulerWorkflow._next_queued_deadline/_expire_queued` handle queued expiry; `ResearchJobWorkflow._remaining`, `_check_deadline`, and the approval timeout cover running/waiting time.

- Job cancellation while queued, running, or waiting for an event.

  > **Implementation:** `src.api.server.cancel_job` submits a cancel event and signals `SchedulerWorkflow.cancel_queued`; `_check_boundary` stops new work at safe boundaries. Integration tests cover all three states.

- A rule for resolving races between approval, cancellation, deadline expiry, and step completion.

  > **Implementation:** `_check_boundary` gives cancellation precedence over deadline at ordinary boundaries. Temporal history orders concurrent signals/results. Once `publish_step` starts, successful publication is the point of no return. Terminal-transition guards prevent later mutation.

### Required Experiments

You must reproduce the following scenarios:

1. Approval arrives on time: the job continues.

   > **Implementation:** E1 in `experiments/run_events.py` and `test_approve_succeeds` continue to `SUCCEEDED` with one publication.

2. Approval does not arrive: the job times out at its deadline.

   > **Implementation:** E2 and `test_deadline_without_approval` end in `TIMED_OUT` through the durable timer.

3. The same event is delivered more than once: no duplicate transition or publication occurs.

   > **Implementation:** E3 and `test_duplicate_approval_event_single_publication` verify deduplication, one transition, and one publication.

4. Approval arrives after cancellation or timeout: the terminal state does not change.

   > **Implementation:** E4 and `test_approval_after_cancel_terminal_immutable` verify `CANCELLED` remains unchanged; terminal immutability has a dedicated test.

5. Approval, cancellation, and step completion occur almost simultaneously: the outcome follows your documented race-resolution rule.

   > **Implementation:** E5 races two requests with publication release. E7 crosses the deadline during publication. E8 races the first decision and cancellation near expiry. Race integration tests assert the documented rule before and after publication.

6. The worker restarts while waiting: the wait state, deadline, and correlation are preserved.

   > **Implementation:** E6 restarts the worker in `WAITING_EVENT`, then completes using the same approval correlation and deadline.

You do not need to interrupt an external call immediately when cancellation is requested. You must describe the cancellation boundaries: when new steps stop being launched, what happens to a late result, and whether completed actions require compensation.

> **Implementation:** `README.md` “States, deadlines and cancellation” describes when new work stops, how an in-flight result is checked at the next boundary, and why publication is the no-return boundary. Publication deduplication avoids duplicate logical registration.

### Metrics

You must measure:

- Latency between event receipt and the corresponding state transition: p50 and p95.

  > **Implementation:** `run_events.py` collects 30+ observations; `_latency_block` computes p50/p95/max/count.

- Number of duplicate and late events handled.

  > **Implementation:** `metrics.event_metrics` separates duplicate IDs, Workflow dedup outcomes, outbox redeliveries, and late events.

- Number of invalid state transitions and changes to terminal states.

  > **Implementation:** `event_metrics` reports invalid events, deliveries after closure and terminal mutations. The integration tests in `test_cancellation.py` and `test_races.py` check that closed jobs retain their outcome.

- Time until processing actually stops after cancellation.

  > **Implementation:** `run_events.py` matches HTTP receipt with the final agent Activity finish and the persisted cancellation separately. See `report/measurements/literature_summary/events_results.json` and the event results in `report/REPORT.md`.

## Part 3. Backpressure and Fair Scheduling

### Assignment

You must add support for jobs of different durations from multiple users. You must control overload and prevent one user's jobs from being indefinitely displaced by other users' work.

> **Implementation:** `JobClass` defines short/long durations, and `JobSpec.tenant_id` identifies users. `SchedulerWorkflow` maintains global/per-user counters, bounded admission, FIFO/fair queues, and tenant round-robin selection.

1. You must limit both the total number of concurrently executing steps and concurrency per user.

   > **Implementation:** `SchedulerWorkflow.running` and `running_per_user`, checked by `_pick_next/_dispatch`, enforce `MAX_CONCURRENCY` and `MAX_PER_USER`; `_decrement` releases both. Tests assert the caps.

2. You must set a queue limit or implement another mechanism to bound accepted work. When the limit is exceeded, you must reject or defer admission with an explicitly observable outcome.

   > **Implementation:** `SchedulerWorkflow.submit` compares `_active_total()` with `queue_limit`, records `REJECTED`, and the API returns HTTP 429. `_active_total` includes queued, running, and approval-waiting jobs.

3. You must implement a fair scheduling policy, such as round-robin across users or weighted fair scheduling. If you use priorities, you must provide protection against starvation, for example through aging.

   > **Implementation:** `_pick_next` implements tenant round-robin with oldest-first order inside each tenant over new and resumed jobs. Per-tenant caps and round-robin protect minority users. Only equal priority `0` is accepted, so priority aging is unnecessary.

4. You must compare your policy with a shared FIFO queue using the same resources and the same incoming job stream.

   > **Implementation:** The alternate `_pick_next` branch selects the oldest eligible job globally. `run_load.py` gives each policy the same seeded stream and limits.

5. You must ensure that jobs waiting only for external approval do not occupy execution slots.

   > **Implementation:** `job_waiting` decrements running counters; `job_resumed` places continuation in `resume_pending`, which reacquires capacity through the picker. `/load` reports waiting separately.

You may schedule at step boundaries without forcibly interrupting a running step. In your report, you must explain the resulting limitations on waiting time for short jobs.

> **Implementation:** Scheduling is nonpreemptive inside a segment. `README.md` “Resource control and fairness” and `report/REPORT.md` “Load design and interpretation” explain that a long segment can delay a short job until a boundary.

### Load Experiment

You must use at least three users and two job classes. For example, you can simulate short steps lasting approximately 1 second and long steps lasting approximately 10 seconds.

> **Implementation:** `run_load.gen_workload` uses alice, bob, and carol with short/long classes. `ResearchJobWorkflow._delay` selects class duration.

You must run three phases: steady load below processing capacity, a burst above capacity, and recovery after the burst. You must configure one user to submit substantially more jobs than the others.

> **Implementation:** `gen_workload` creates steady arrivals followed by a burst; `run_once` samples through full drain and records steady/burst maxima, queue growth, and recovery. Alice submits 120 of 200 jobs; bob and carol submit 40 each.

For each policy, you must perform at least three runs with identical parameters and recorded random seeds. You must choose a workload large enough to collect sufficient completed jobs for each class and user to calculate distributions. You must report the absolute number of observations alongside p95.

> **Implementation:** The [paired load experiment](README.md#fair-scheduling-and-fifo) runs FIFO and round robin for seeds 1, 2 and 3 with identical workloads and limits. Each run completes 200 jobs with at least 20 observations per user and class. `report_gen.load_tables` prints the sample count beside p95.

### Metrics

You must collect and explain the following metrics:

| Metric | What it shows | Implementation and reporting |
| --- | --- | --- |
| p50/p95 waiting time by user and job class | How scheduling affects different groups of jobs. | `metrics.compute_metrics` produces per-group distributions with sample counts; `report_gen.load_tables` renders them. |
| Maximum waiting time and age of the oldest queued job | Whether there are signs of starvation. | Job timestamps provide `wait_max`; `/load` snapshots use `SchedulerWorkflow.get_load().oldest_queued_age_seconds` and write CSV. |
| Completed jobs per second | Processing throughput. | `metrics.compute_metrics` calculates throughput from creation/completion timestamps. |
| Queue length and active steps over time | How the system limits workload and recovers. | `run_load.run_once` samples `/load` into CSV with queued/running/waiting/active counters and continuously checks limits. |
| Rejected jobs and jobs whose deadlines have expired | The cost of your chosen overload policy. | The driver counts HTTP 429; `compute_metrics` counts `REJECTED`/`TIMED_OUT`. The queue-limit run records the exact rejection count in `rejection_results.json`. |
| Share of processed work by user | Whether resource allocation matches the configured quotas or weights. | `JobRegistry.record_work`, `read_work_totals`, and `compute_metrics` calculate per-user Activity-time shares, including during saturation. |

Fair scheduling does not have to improve every metric. You must explain the trade-offs between throughput, latency, priorities, and user isolation.

> **Implementation:** `report/REPORT.md` explains that fair scheduling improves minority-user latency/isolation but need not improve overall p95 or throughput. It discusses equal priorities, per-tenant caps, nonpreemption, and observed rather than formal non-starvation. Rejection, contention, sustained, and imbalanced-overload experiments add evidence.

## Deliverables

You must submit:

1. Source code with pinned dependencies and infrastructure configuration.

   > **Implementation:** The source is in `src/`. `requirements.txt` pins the dependencies. `Dockerfile` and `docker-compose.yml` define the runtime.

2. A README explaining your stack choice, component architecture, state model, and setup instructions.

   > **Implementation:** `README.md` documents workflow, setup, Docker, API, architecture/guarantees, states/races, fairness, reproduction, and limitations.

3. Commands or scripts to reproduce failures, duplicate event delivery, and load.

   > **Implementation:** The [reproduction commands](README.md#test-and-reproduce) use the Compose runner for recovery, event delivery, scheduling and live reviews.

4. Automated checks for key guarantees: idempotency, recovery, terminal states, cancellation, and concurrency limits.

   > **Implementation:** Tests in `tests/unit/` and `tests/integration/` cover idempotency, outbox recovery, terminal states, cancellation/races, deadlines, admission, rollovers, fairness, and concurrency. `tests/run_integration_suite.py` boots an isolated stack and verifies cleanup.

5. A report containing environment details, raw measurements, tables or charts, and an explanation of the results.

   > **Implementation:** `report/REPORT.md` presents the findings. `experiments/report_gen.py` builds the tables and chart from the JSON and CSV files in `report/measurements/literature_summary/`. The live review and model usage have separate files.

You must include everything in a Git repository. In your report, you must also answer:

> **Implementation:** Source, infrastructure, tests, experiments, report, and raw measurements are repository files. Runtime state and secrets are ignored.

- Where is job state stored?

  > **Implementation/answer:** Authoritative progress, timers, and signals are in Temporal history. SQLite `JobRegistry` stores query projection, idempotency keys, event outbox, publications, and measurements.

- What happens if a failure occurs between a state update and publication of the next event?

  > **Implementation/answer:** Temporal records commands/history and replays an interrupted Workflow Task. For API-to-Workflow delivery, `register_event` transactionally stores a pending outbox row and `_outbox_relay/_relay_once` retries it.

- Which operations may be repeated, and how do you limit the consequences of retries?

  > **Implementation/answer:** Activities/LLM/search and physical Signal delivery may repeat. Retry caps/timeouts bound calls; event IDs deduplicate transitions; a unique publication ID deduplicates the logical side effect.

- How do you resolve races between cancellation, deadline expiry, and completion?

  > **Implementation/answer:** `_check_boundary` checks cancellation before deadline; Temporal history orders signals/results; successful publication already in flight is the point of no return; terminal transitions are immutable.

- What ensures fairness, and what happens during sustained overload?

  > **Implementation/answer:** Tenant round-robin plus global/per-tenant caps provide isolation. Bounded admission rejects excess with HTTP 429/`REJECTED`. Sustained experiments measure progress and work shares before drain.

- Which guarantees come from your chosen infrastructure, and which do you implement in application code?

  > **Implementation/answer:** Temporal supplies durable history, replay, timers, Activity retry/redelivery, and worker recovery. Application code supplies idempotency, publication/event deduplication, outbox, state/race policy, admission, fair scheduling, budgets, and observability.

## Acceptance and Grading Criteria

| Area | Points | Criterion | Implementation evidence |
| --- | ---: | --- | --- |
| Recovery and idempotency | 30 | You reproduce failures, demonstrate job resumption, and ensure that redelivery does not duplicate a logical publication. | `run_failures.py` records attempts and unique publications across worker restarts and lost acknowledgments. |
| Event-driven lifecycle | 25 | You demonstrate external events, deadlines, cancellation, duplicate handling, and the documented race-resolution rules. | `run_events.py`, Signal/outbox code, and integration tests for approval, deadlines, cancellation, duplicates, races, restart, and terminal immutability. |
| Backpressure and scheduling | 25 | You bound resource use and admission, implement a fair policy, and compare it with FIFO. | Scheduler limit/admission/picker code; six seeded FIFO/fair runs; rejection, contention, sustained, and imbalanced-overload experiments. |
| Reproducibility and analysis | 20 | You provide working setup instructions, reproducible scenarios, and measurements that support your conclusions and stated limitations. | Docker Compose commands, pinned dependencies, raw measurements, tables and chart from `experiments/report_gen.py`, and the saved DeepSeek review. |
| **Total** | **100** | | |

## Useful Links

You may refer to the following documentation:

- [FastStream: message acknowledgments and broker-specific behavior](https://faststream.ag2.ai/latest/getting-started/acknowledgement/).
- [FastStream: RabbitMQ message acknowledgments](https://faststream.ag2.ai/latest/rabbit/ack/).
- [Temporal: Workflows and recovery through event history](https://docs.temporal.io/workflows).
- [Temporal: Workflow determinism](https://docs.temporal.io/workflow-definition).
- [Temporal: AI application examples](https://docs.temporal.io/ai/cookbook).
