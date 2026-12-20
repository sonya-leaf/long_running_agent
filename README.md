# Fieldnotes

A local workspace for **long-running literature reviews**. Submit a research
question, inspect the draft, then approve, reject or cancel. Temporal keeps
progress across worker restarts. A local publication service registers each
approved report under a unique ID.

[Evaluation and charts](report/REPORT.md) · [Raw measurements](report/measurements/literature_summary/) · [Published example](report/measurements/literature_summary/example_summary.md) · [Assignment](task-long-running-agents-en.md)

| Requirement | Reproduction | Evidence |
| --- | --- | --- |
| Recovery and publication deduplication | [Interrupt a worker or lose an acknowledgment](experiments/run_failures.py) | [10 scenarios and attempt counts](report/REPORT.md#recovery-and-idempotency) |
| Events and cancellation | [Race decisions, deadlines and completions](experiments/run_events.py) | [Event outcomes and latencies](report/REPORT.md#external-events) |
| Admission and fair scheduling | [Replay identical arrival streams](experiments/run_load.py) | [FIFO and round robin across three seeds](report/REPORT.md#scheduling-under-a-burst) |
| Live model | [Run an isolated review](experiments/run_real_llm.py) | [DeepSeek usage and step history](report/measurements/literature_summary/real_llm_results.json) |
| Reproducibility | [Rebuild the tables and chart](experiments/report_gen.py) | [Environment](report/REPORT.md#environment-and-method) and [design decisions](report/REPORT.md#six-design-answers) |

## QuickStart

### 1. Prepare a clean checkout

Install Docker Desktop or Docker Engine with Compose v2 and start the
engine in Linux container mode. Open a terminal in the cloned directory
containing `docker-compose.yml`. Keep ports 8000, 7233 and 8233 available.
The first build needs internet access to download images and Python packages.
The default review uses simulated papers and model responses. No API key,
local Python installation or `.env` file is required.

```sh
docker compose version
docker compose config --quiet
```

### 2. Build and start the services

```sh
docker compose up -d --build --wait
docker compose ps
docker compose exec api python -m src.cli load
```

Expect a running worker, a healthy API and a healthy Temporal server.
On a fresh workspace, `active_total` is zero and both providers are `mock`.
If startup fails, inspect `docker compose logs --tail 100 api worker temporal`.

### 3. Publish your first review

1. Open [Fieldnotes](http://127.0.0.1:8000/) and select **Use example question**.
2. Keep the default tenant, job class and deadline. Select **Start review**.
3. When the job shows **Awaiting approval**, inspect the draft and its
   sources. **Job activity** shows the duration of each attempt.
4. Select **Approve & publish**. Wait for **Published** and download the
   Markdown file. The report stays local.
5. Select **New review** to try **Reject draft** or **Cancel job**.
   Find a job by ID in [Temporal UI](http://127.0.0.1:8233/) to inspect
   the workflow history.

### 4. Try a worker restart

Use a workspace with no other active jobs. Start a review and wait for
**Awaiting approval**. Run `docker compose stop worker`, then reload the
dashboard. SQLite should serve the same draft in read-only mode. Run
`docker compose start worker` and approve before the original deadline.
The same job should finish with one publication. The [automated recovery
scenarios](#test-and-reproduce) also interrupt work during an Activity.

### 5. Stop or resume

`docker compose down` stops the services and preserves the named volumes.
Run `docker compose up -d --build --wait` to resume or apply code changes.

For a **destructive reset**, first finish any active reviews and experiments.
`docker compose --profile tools down --volumes` removes the project's
Temporal history, job registry and local publications. The next startup
creates empty volumes. The command leaves the private `.env` file, the
submitted report and host-side experiment files in place.

## Terminal client

The [CLI](src/cli.py) runs inside the API container. Submit a review, then
replace `JOB_ID` with the printed ID and `APPROVAL_ID` with the value from
`status`. Use a fresh request key for each new review.

```sh
docker compose exec api python -m src.cli submit "How is citation quality evaluated?" --key example-1
docker compose exec api python -m src.cli status JOB_ID --wait 60
docker compose exec api python -m src.cli report JOB_ID
docker compose exec api python -m src.cli approve JOB_ID APPROVAL_ID --event-id decision-1
docker compose exec api python -m src.cli status JOB_ID --wait 60
docker compose exec api python -m src.cli activity JOB_ID
```

Use `reject` in place of `approve` to decline the draft, or `cancel JOB_ID`
to stop a job. If a response is lost, retry with the same arguments and ID.
The [API explorer](http://127.0.0.1:8000/docs) exposes the HTTP operations.

## Architecture and guarantees

Temporal handles long waits, durable timers, retry backoff and replay on
a replacement worker. Workflow code uses Temporal time and recorded inputs.
Activities handle nondeterministic operations such as model calls, search,
filesystem access and SQLite writes.

```mermaid
flowchart LR
    UI[Dashboard or client] --> API[FastAPI]
    API -->|register and query| DB[(SQLite)]
    API -->|submit| S[SchedulerWorkflow]
    S -->|start or grant slot| J[ResearchJobWorkflow]
    API -->|approval or cancel| J
    J -->|waiting, resumed, done| S
    J --> A[Worker Activities]
    A --> T[Search and LLM]
    A --> F[Markdown files]
    A -->|status and publication| DB
```

| Concern | Durable owner and implementation |
| --- | --- |
| Progress | Temporal history stores commands, timers, Signals and completed Activity results. The [review](src/orchestration/job.py) and [scheduler](src/orchestration/scheduler.py) workflows carry the phase, intermediate outputs, deadline, decision, event history and limits across continue-as-new. |
| HTTP registration | [JobRegistry](src/storage/registry.py) uses a local SQLite database in WAL mode. One transaction stores the job, its idempotency key and a pending submission. After a crash the API checks admission on startup and every two seconds, resubmitting the original ID if needed. A Signal acknowledgment or worker projection clears the pending row. |
| Delivery | [FastAPI](src/api/server.py) commits the envelope and pending delivery together. If an active workflow is temporarily unavailable, the event stays pending. A relay retries on startup and with 1–5 s backoff. Temporal can accept a Signal before the workflow processes it. |
| Side effects | [ReportStore](src/agent/publication.py) replaces a job-specific file atomically. The receiver registers one publication per job ID. An identical retry returns the original timestamp. Reusing the ID with different content fails permanently. |
| Review access | SQLite stores a copy of the draft, correlation and evidence in the same transaction as the waiting state. If a live query fails, `status_source` is `snapshot` and the dashboard shows a read-only draft. Leaving the wait removes the temporary copy. Terminal projections preserve the final status and evidence. |
| Observability | `structured.log` records transitions, events and Activity starts and finishes. Join on `job_id`, then use `run_id`, `activity_id` and `attempt` to distinguish retries from follow-up searches. Trace event deliveries by `event_id`. `correlated.log` captures step starts before fault injection. |

### Workflow

1. Plan one query from the request and retrieve papers. The live tool reads
   arXiv abstracts and bounded PDF text when available.
2. Review evidence. The model can propose distinct follow-up queries or move on.
   A depleted budget produces a limited-evidence review. The workflow retains
   queries, papers, per-paper notes and the reason for the decision.
3. Build an outline and draft. The live summary must cite every included
   paper by ID. The application adds reference URLs and evidence labels
   from retrieval metadata. Human review is essential for judging whether
   each claim follows from the cited evidence.
4. Save the approved text and publish it locally. A rejected draft ends in
   `FAILED` with an explicit reason.

### States, deadlines and cancellation

`QUEUED → RUNNING → WAITING_EVENT → RUNNING → SUCCEEDED` is the normal path.
`FAILED`, `CANCELLED`, `TIMED_OUT` and `SUCCEEDED` are immutable terminal
outcomes. `REJECTED` is a final admission decision before execution.

- The absolute deadline starts at creation and includes queueing, approval
  and waiting to reacquire a slot. Timers survive worker downtime.
- The scheduler can cancel queued work. For a running job the worker checks
  cancellation, then deadline, at safe boundaries. An in-flight operation
  and its retry policy can finish first. A late draft cannot launch another
  step after cancellation. A saved file may remain if publication never starts.
- Temporal history orders concurrent signals and completions. The first valid
  decision fixes the approval. Once the workflow receives cancellation,
  further approval attempts leave the decision unchanged. Cancellation
  can still stop the job before publication. Once publication starts,
  success wins over a later cancellation or deadline. There is no automatic
  compensation for a committed publication.

### Resource control and fairness

The scheduler reserves capacity for one sequential execution segment per
job. Approval releases both global and tenant slots. After approval a
continuation competes for a slot alongside new jobs. `/load` counts it as
queued while the job itself has left the approval state. A resumed job
retains its original age. If several jobs arrive in the same workflow tick,
new schedulers use recorded Signal order to break ties. Schedulers created
before this change retain the former ID ordering to keep replay stable.

The job sends `job_waiting`, `job_resumed` and `job_done` to the scheduler
by workflow ID, so a scheduler rollover does not change the destination.
If Temporal reports a failed signal, the job retries after one second
and then two seconds. Cancellation and expiry can stop a pending slot
change. If all three attempts to report a wait or resume fail, the job
fails and sends `job_done`.

Completion delivery continues even after cancellation or expiry. After
three failed sends, an Activity stores the job and scheduler IDs in
SQLite. The API relay retries until Temporal accepts the signal. Repeated
`job_done` signals release capacity only once. Recovery requires the
registry, the API relay and a running scheduler with the recorded ID.
The relay cannot reconstruct a deleted scheduler's state.

| Setting | Default | Meaning |
| --- | --- | --- |
| `POLICY` | `fair` | Round robin across eligible tenants, oldest first within each. `fifo` selects the oldest eligible job globally. |
| `MAX_CONCURRENCY` / `MAX_PER_USER` | 4 / 2 | Concurrent execution segments globally and per tenant |
| `QUEUE_LIMIT` | 40 | All admitted unfinished jobs including approval waits |
| `DEFAULT_DEADLINE_SECONDS` | 600 | End-to-end time budget |
| `MAX_STEPS` / `MAX_EVENTS_PER_JOB` | 40 / 1000 | Step budget and event threshold for history rollover |
| `REVIEW_SEARCH_MAX_ROUNDS` / `REVIEW_SEARCH_MAX_QUERIES` | 2 / 3 | Follow-up search rounds and queries per round |
| `ACTIVITY_MAX_ATTEMPTS` / `ACTIVITY_START_TO_CLOSE` | 3 / 60 s | Physical attempts including the first, and timeout per attempt |
| `ACTIVITY_INITIAL_INTERVAL` / `ACTIVITY_MAX_INTERVAL` | 1 s / 10 s | Retry delay doubles after each failure up to the cap |
| `DELAY_SHORT_MAX` / `DELAY_LONG_MAX` | 0.4 / 3 s | Simulated delay per timed step |

There is one priority, `0`. A long segment can delay a short job. Round
robin limits displacement when a tenant is eligible. It cannot provide a
fixed waiting-time bound under overload. Jobs beyond capacity receive HTTP 429.
The API also limits concurrent admission checks to eight. Clients can wait
for an admission check before the scheduler sees their jobs.

Transport errors, HTTP 408, 429 and 5xx are retryable. Other 4xx responses
are permanent. Activity heartbeats share the attempt timeout. A lost
response can repeat a physical request, including a billable model call.
Live defaults limit each search to five results, each PDF to 16 MiB, 30
pages and 20,000 extracted characters, and each completion to 4,096 tokens.

## API

Requests and responses use JSON except the Markdown download. [Input
contracts](src/api/schemas.py) and [the Python client](src/api/client.py)
are the quickest references when extending the app.

| Method and path | Behavior |
| --- | --- |
| `POST /jobs` | Create a review. Supply a unique `idempotency_key` for safe retries. |
| `GET /jobs` | List the local status projections, with the original request. |
| `GET /jobs/{job_id}` | Inspect live progress, deadline and `pending_approval_id`. The registry supplies a fallback during an outage. |
| `GET /jobs/{job_id}/report` | Read the exact draft or published Markdown as plain text. HTTP 409 means unavailable. |
| `GET /jobs/{job_id}/activity?limit=20` | Inspect the latest timed step attempts and event deliveries, each newest first. The limit applies independently to both lists (1–100). Event payloads are omitted. |
| `POST /jobs/{job_id}/events` | Submit a correlated approval, cancellation or diagnostic event. |
| `POST /jobs/{job_id}/cancel` | Convenience cancellation with a generated event ID. |
| `GET /load` | Read scheduler counters, tenant usage, capacity and adapter names. |

Submit a job using the [API explorer](http://127.0.0.1:8000/docs) or the
[terminal client](#terminal-client).

A new admission returns 202. The same key and payload return 200 with the
original ID, even after completion. A changed payload returns 409. On 503,
retry with the same key. A rejected submission keeps its ID. Use a fresh
key to try again after capacity becomes available. Pick `short` or `long`,
set `max_loop_iterations` to 1–20 (default 3), and specify either relative
seconds or a timezone-aware ISO 8601 `deadline_iso`. Invalid inputs return 422.

An event consists of the `job_id` in the URL and these three body fields.
Read the approval ID from a waiting job before sending this example.

```json
{
  "event_id": "decision-1",
  "event_type": "approval",
  "payload": {"approval_id": "<pending_approval_id>", "decision": "approve"}
}
```

- A decision can be `approve` or `reject`. A `cancel` event takes `{}`.
  A `test_event` records a diagnostic payload without changing the state.
  Payloads are limited to 8,192 serialized characters.
- Event IDs are globally unique. Reuse an ID only for the identical job,
  type and payload. The same envelope is deduplicated. A conflict returns
  409. On 503 the outbox may still deliver the event, so retry its original ID.
- Invalid queued events and terminal events receive a final outcome in
  the registration transaction. A crash before the HTTP response leaves
  no outgoing signal for these envelopes.
- An early approval is ineligible even if replayed during a later wait.
  A queued approval returns 409. Wrong correlations and late or terminal
  deliveries have explicit outcomes. Poll the job for the resulting state.

## Test and reproduce

Build the image using [QuickStart](#quickstart). Run commands sequentially
from the repository root. Tests and simulations use mock providers.

```sh
docker compose run --rm checks
docker compose run --rm runner
```

`checks` runs Ruff and the unit tests offline.
`runner` starts the integration suite in its own API and worker processes
with a fresh SQLite registry and a unique Temporal task queue. Compose
starts `test-temporal` for these commands. This headless dev server keeps
state in memory and has no published ports. The dashboard continues using
its own persistent server. Keep the test server running while testing
worker restarts. To discard test histories afterwards, run
`docker compose --profile tools rm -s -f test-temporal`.

The integration suite checks for unfinished workflows during teardown.
To run a subset, use
`docker compose run --rm runner tests.run_integration_suite -k test_events`.

### Recovery, events and admission

```sh
docker compose run --rm runner experiments.run_failures
docker compose run --rm runner experiments.run_events
docker compose run --rm runner experiments.run_load --reject
```

The first command kills and restarts workers and simulates a lost publication
acknowledgment. It also runs two uninterrupted controls with the same step
delays as the restart trials. The second delivers duplicate and late events and races
approval against cancellation and deadlines. It waits for a step to start
before cancelling each latency sample. In `events_results.json`,
`cancel_to_last_activity_latency` measures the time from HTTP receipt until
the last agent step finishes. `cancel_receipt_latency` measures the time
until SQLite records `CANCELLED`. Use the paired timestamps in
`cancellation_samples` to measure the delay between these two events.

The third command offers 40 jobs with an admission limit of four.

The runner writes to `data/docker/report/measurements/literature_summary/`.
A repeated experiment replaces its own files in that directory. The submitted
report and interactive workspace keep their original data.

### Fair scheduling and FIFO

```sh
docker compose run --rm runner experiments.run_load --both --seeds 1,2,3
docker compose run --rm runner experiments.run_load --contention
docker compose run --rm runner experiments.run_load --sustained
docker compose run --rm runner experiments.run_load --sustained-fairness
```

The first comparison submits 1,200 jobs across six runs. Both policies
receive the same seeded arrivals and resource limits. The remaining
commands compare simultaneous arrivals, sustained overload and an
imbalanced tenant mix. See [the report](report/REPORT.md#scheduling-under-a-burst)
for the workload, sample counts and results.

To update the submitted tables intentionally, review the new JSON and CSV
files and copy the complete batches into
`report/measurements/literature_summary/`. From the repository root,
`python -m experiments.report_gen` rebuilds the tables and chart with
the Python standard library. Review the surrounding analysis after
regeneration. The generator leaves the narrative unchanged.

## Live DeepSeek review

You can read the [saved review](report/measurements/literature_summary/example_summary.md)
and [token counts](report/measurements/literature_summary/real_llm_results.json)
offline. Running a new review **incurs API charges**.

1. Complete [QuickStart](#quickstart). Store `LLM_API_KEY` in a private
   `.env` in the repository root. Keep the key out of version control.
2. Run one review.

```sh
docker compose run --rm -e LLM_API_KEY runner experiments.run_real_llm
```

If your private file is one level above the repository, use
`docker compose --env-file ../.env run --rm -e LLM_API_KEY runner experiments.run_real_llm`
instead. The runner sends the question and retrieved public
arXiv evidence to DeepSeek. It allows one follow-up search, up to three
papers per search and two attempts per step. The experiment approves the
draft automatically and verifies that the saved text, published copy and
approved draft match. It checks for a single registration and waits for
the Temporal result before shutdown. The dashboard keeps its current mode.

For interactive live reviews, set `HARNESS_FORCE_MOCK=0`,
`LLM_PROVIDER=deepseek`, `SEARCH_PROVIDER=arxiv` and `LLM_API_KEY` in
`.env` using [the template](.env.example). Wait for active jobs to finish
and run `docker compose up -d --wait`. Restore `HARNESS_FORCE_MOCK=1`
and repeat the command to return to mock mode.

## Scope

This is a single-host teaching system. The tenant field controls scheduling.
The API has no authentication. Keep the ports bound to loopback and use a
trusted machine. Temporal history, the SQLite registry and saved reports
belong to the same workspace. Keep their volumes together.
