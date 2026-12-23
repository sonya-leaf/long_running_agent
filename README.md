# Fieldnotes

Fieldnotes turns a research question into a literature review. The agent
searches for papers, assesses the evidence and drafts a report. You decide
whether to publish the draft as a local Markdown file.

[Live setup](#live-deepseek-review) · [Tests and experiments](#test-and-reproduce) · [Experiment report](report/REPORT.md) · [Published example](report/measurements/literature_summary/example_summary.md) · [Assignment](task-long-running-agents-en.md)

## QuickStart

### 1. Build and start

Use Docker Desktop or Docker Engine with Compose v2 and Linux containers.
Start Docker, open the repository root (the directory with `docker-compose.yml`)
and check that ports 8000, 7233 and 8233 are free. The first build downloads
images and packages. The defaults simulate search and model responses, so
you can start without a local Python installation, an API key or a `.env` file.

```sh
docker compose version
docker compose config --quiet
docker compose up -d --build --wait
docker compose ps
docker compose exec api python -m src.cli load
```

On a fresh start, `active_total` is zero and both providers are `mock`.
If startup fails, run `docker compose logs --tail 100 api worker temporal`.

### 2. Publish a review

1. Open [Fieldnotes](http://127.0.0.1:8000/), select **Use example question**
   and click **Start review**.
2. At **Awaiting approval**, check the draft and sources. **Job activity**
   shows individual attempts. Search for the job ID in [Temporal UI](http://127.0.0.1:8233/)
   to inspect the workflow history.
3. Select **Approve & publish**. At **Published**, download the Markdown file.
   Use **New review** to try **Reject draft** or **Cancel job**.

### 3. Try a worker restart

With one job awaiting approval, run `docker compose stop worker` and reload
the dashboard. The scheduler becomes unavailable, but the draft remains
readable from SQLite. Run `docker compose start worker` and approve the same
draft before its original deadline. Expect one publication.

### 4. Stop, resume or reset

| Action | Command |
| --- | --- |
| Stop the workspace and test services | `docker compose --profile tools stop` |
| Resume the workspace | `docker compose up -d --wait` |
| Rebuild after code changes | `docker compose up -d --build --wait` |
| **Delete the workspace** | `docker compose --profile tools down --volumes` |

Keep `temporal-data` (history) and `harness-data` (registry, logs and reports)
together. Deleting the volumes erases jobs and publications. The host files
in `data/docker/report/`, `report/` and `.env` survive a reset.

## Terminal client

Run the [CLI](src/cli.py) inside the API container. Replace `JOB_ID` with the
ID from `submit` and `APPROVAL_ID` with the approval ID from `status`.
`--wait 60` polls for up to a minute until approval is needed or the job closes.

```sh
docker compose exec api python -m src.cli submit "How is citation quality evaluated?" --key example-1
docker compose exec api python -m src.cli status JOB_ID --wait 60
docker compose exec api python -m src.cli report JOB_ID
docker compose exec api python -m src.cli approve JOB_ID APPROVAL_ID --event-id decision-1
docker compose exec api python -m src.cli status JOB_ID --wait 60
docker compose exec api python -m src.cli activity JOB_ID
```

Use `reject` in place of `approve` or run `cancel JOB_ID --event-id cancel-1`.
Choose fresh keys and event IDs for a new review. Reuse the originals if a response is lost.

## Architecture and guarantees

Temporal records workflow history so a replacement worker can resume a job
after a crash or a long wait. [Workflow code](src/orchestration/job.py) uses
recorded inputs and Temporal time for deterministic replay. [Activities](src/orchestration/activities.py)
handle calls to external services, file operations and database writes.

```mermaid
flowchart LR
    Client[Dashboard, CLI or HTTP client] --> API[FastAPI]
    API -->|register and read| DB[(SQLite)]
    API -->|submit| S[SchedulerWorkflow]
    S -->|start or grant slot| J[ResearchJobWorkflow]
    API -->|decision or cancel| J
    J -->|waiting, resumed, done| S
    J --> A[Worker Activities]
    A --> T[Search and LLM]
    A --> F[Markdown files]
    A -->|status and publication| DB
```

- **Progress.** Temporal stores Signals, timers and completed Activity results.
  Continue-As-New carries the job phase, evidence, draft, decision, deadline
  and limits into a new history. The scheduler carries its queues and active jobs.
- **Delivery.** The [SQLite registry](src/storage/registry.py) uses WAL mode.
  It commits each job or deliverable event and its pending send in one transaction.
  The [API relay](src/api/server.py) checks pending submissions at startup and
  every two seconds. Event retries back off from 1 to 5 s. Delivery is at least
  once. A Signal acknowledgment confirms receipt by Temporal. Poll for the job state.
- **Read access.** The registry saves the draft, evidence and approval ID when
  the job enters the wait. If a live query fails, the dashboard shows a read-only
  snapshot (`status_source=snapshot`). Leaving the wait clears the temporary draft.
- **Publication.** [ReportStore](src/agent/publication.py) replaces a job's file
  atomically. The receiver registers one publication per job ID. An identical
  retry returns the original timestamp. Conflicting content fails permanently.
- **Tracing.** In `/app/data/structured.log`, filter by `job_id`. Use `run_id`,
  `activity_id` and `attempt` to distinguish retries from new steps, and `event_id`
  to trace delivery. `correlated.log` records step starts before fault injection.

The API has no authentication. Tenant IDs control scheduling only. Keep the
ports on loopback and use a trusted host.

### Workflow

1. The [agent](src/agent/literature.py) plans one query. Live search retrieves
   arXiv abstracts and PDF excerpts where available.
2. The model assesses relevance and proposes follow-up queries or proceeds
   to drafting. Each new round merges papers by ID and reassesses the full
   set. If the search budget runs out, the review flags the evidence gap.
3. The agent outlines and drafts the review. The live draft must cite exactly
   the papers marked relevant. The application adds URLs and evidence labels.
   The reviewer checks whether the sources support the claims.
4. Approval lets the agent save and publish the draft. Rejection ends the job
   in `FAILED` with a reason.

### States, deadlines and cancellation

`QUEUED → RUNNING → WAITING_EVENT → RUNNING → SUCCEEDED`

- The deadline runs from creation through queueing, review and slot reacquisition.
  `SUCCEEDED`, `FAILED`, `CANCELLED` and `TIMED_OUT` are final. `REJECTED`
  means the scheduler refused admission before execution.
- The scheduler can cancel queued work. At step boundaries the workflow checks
  cancellation before expiry. An Activity and its retries can finish first.
  A saved file may remain if cancellation prevents publication.
- Temporal orders Signals, timers and results. The first valid decision is final.
  Cancellation can still stop an approved job. If an in-flight publication
  succeeds, the job succeeds even if cancellation or expiry intervened.

### Resource control and fairness

The [scheduler](src/orchestration/scheduler.py) reserves a slot for each
uninterrupted sequence of steps. Entering `WAITING_EVENT` frees both global
and tenant slots. Approval returns the job to `RUNNING`, but `/load` counts it
as queued until it regains a slot. It retains its original admission age.

| Compose setting | Default | Effect |
| --- | --- | --- |
| `POLICY` | `fair` | Round robin across eligible tenants, oldest first within each. `fifo` takes the oldest eligible job globally. |
| `MAX_CONCURRENCY` / `MAX_PER_USER` | 4 / 2 | Global and per-tenant execution slots |
| `QUEUE_LIMIT` | 40 | Maximum unfinished jobs, including approval waits |
| `DEFAULT_DEADLINE_SECONDS` | 600 | End-to-end deadline |
| `MAX_STEPS` | 40 | Logical steps per job, excluding retries |

The API processes up to eight admission checks at once. Further requests
wait for a check. Only a full `QUEUE_LIMIT` triggers HTTP 429. All jobs have
priority 0. Dispatch is nonpreemptive. Same-tick arrivals follow Signal order.
Older histories retain ID ordering for replay. The scheduler records its policy
and limits at creation, so a restart preserves them.

Jobs send `job_waiting`, `job_resumed` and `job_done` to the scheduler by workflow
ID. Failed sends retry after 1 s and 2 s. Cancellation or expiry can interrupt
a slot change. Three failed attempts to report a slot change fail the job.
If all three `job_done` attempts fail, an Activity saves the notification in
SQLite for the API relay. Duplicate completions release capacity once.
Recovery requires the original scheduler and registry.

### Application limits

The [application](src/config.py) also sets limits that the supplied Compose
file does not expose through `.env`.

- **Workflow.** History rolls over after 1,000 events. Simulated steps take
  up to 0.4 s (short) or 3 s (long) of artificial delay.
- **Search.** Each round returns up to five papers across all queries.
  The agent can request up to two follow-up rounds of three queries each.
  A lower `max_loop_iterations` limits the total rounds, including the first.
- **Evidence.** Each PDF is limited to 16 MiB, 30 pages and 20,000 extracted
  characters. Each model completion allows 4,096 tokens.

[Activity retries](src/orchestration/execution.py) allow three attempts, with
60 s start-to-close and heartbeat timeouts. Backoff starts at 1 s and doubles
up to 10 s. Transport errors and HTTP 408, 429 and 5xx are retryable. Other
4xx errors are permanent. A retry can incur another model charge.

## API

Use [Swagger UI](http://127.0.0.1:8000/docs) to try the [request schemas](src/api/schemas.py).
Responses are JSON except for the Markdown download.

| Endpoint | Purpose |
| --- | --- |
| `POST /jobs` | Submit a review |
| `GET /jobs` | List local status records and requests |
| `GET /jobs/{job_id}` | Read progress, deadline and `pending_approval_id` |
| `GET /jobs/{job_id}/report` | Read the draft or publication as text, or 409 if unavailable |
| `GET /jobs/{job_id}/activity?limit=20` | List recent attempts and deliveries, newest first, without event payloads. Limit 1–100 per list. |
| `POST /jobs/{job_id}/events` | Send a decision, cancellation or diagnostic event |
| `POST /jobs/{job_id}/cancel` | Cancel with a generated event ID |
| `GET /load` | Inspect capacity, tenant usage and providers |

### Submitting a job

```json
{"tenant_id": "alice", "request": "How is citation quality evaluated?", "idempotency_key": "review-1"}
```

Optional fields include `job_class` (`short` by default, or `long`),
`max_loop_iterations` (1–20, default 3) and either `deadline_seconds` or a
timezone-aware ISO 8601 `deadline_iso`. Invalid input returns 422.

A new admission returns 202. Without an explicit key, the API generates one
per submission. The same key and payload return 200 with the original ID,
even after completion. Changed input returns 409. After a 429, wait for
capacity and submit with a new key.

### Sending an event

The URL identifies the job. For approval, copy `pending_approval_id` from its status.

```json
{
  "event_id": "decision-1",
  "event_type": "approval",
  "payload": {"approval_id": "<pending_approval_id>", "decision": "approve"}
}
```

- Decisions are `approve` or `reject`. Send `{}` for `cancel`. A `test_event`
  records diagnostics without changing state. Payloads allow 8,192 serialized characters.
- Event IDs are globally unique. Repeating the same envelope is safe. Changing
  the job, type or payload under the same ID returns 409. After a 503, retry
  with the original event ID or submission key because delivery may still succeed.
- Approval while queued returns 409. Early decisions stay invalid on replay.
  Mismatched, late and post-completion decisions cannot change the job.

## Test and reproduce

After [building the image](#quickstart), run these commands in order.
`checks` runs Ruff and unit tests offline. `runner` runs integration tests by
default. Each suite uses separate API and worker processes, a fresh SQLite
registry and a unique task queue on the in-memory `test-temporal` server.

```sh
docker compose run --rm checks
docker compose run --rm runner
```

For a subset, use `docker compose run --rm runner tests.run_integration_suite -k test_events`.
Keep the test server running during restart trials. After testing, discard its
history with `docker compose --profile tools rm -s -f test-temporal`.

### Recovery, events and admission

The three commands test worker crashes and retries, duplicate events and
races, then admission under a limit of four unfinished jobs.

```sh
docker compose run --rm runner experiments.run_failures
docker compose run --rm runner experiments.run_events
docker compose run --rm runner experiments.run_load --reject
```

The first command runs four blocks of four long jobs, then six short fault
checks. Each block rotates the order of the uninterrupted job and three
worker restarts. Allow about 12 minutes for the full recovery suite.

### Fair scheduling and FIFO

Compare both policies on three matched arrival streams, then on simultaneous
arrivals, balanced overload and an imbalanced tenant mix.

```sh
docker compose run --rm runner experiments.run_load --both --seeds 1,2,3
docker compose run --rm runner experiments.run_load --contention
docker compose run --rm runner experiments.run_load --sustained
docker compose run --rm runner experiments.run_load --sustained-fairness
```

## Live DeepSeek review

**A live run incurs API charges.** Set `LLM_API_KEY` in a private `.env` at
the repository root. Keep the key out of version control.

```sh
docker compose run --rm -e LLM_API_KEY runner experiments.run_real_llm
```

If the file is one level above the repository, insert `--env-file ../.env`
after `docker compose`. The runner sends the question and public arXiv
evidence to DeepSeek. It allows one follow-up round, three papers per round
and two attempts per step. It approves automatically and checks the saved
and published text against the draft, with one registration.

For **interactive** live reviews, set `HARNESS_FORCE_MOCK=0`,
`LLM_PROVIDER=deepseek` and `SEARCH_PROVIDER=arxiv` alongside the key
in `.env` (see [template](.env.example)). Let active jobs finish, run
`docker compose up -d --wait` and check `load`. Restore `HARNESS_FORCE_MOCK=1`
and repeat to return to simulated providers.

## Refresh the report

The runner replaces its own outputs in `data/docker/report/measurements/literature_summary/`.
The interactive workspace and [published measurements](report/measurements/literature_summary/)
stay separate. To update the report, review the outputs and copy complete
batches into `report/measurements/literature_summary/`.

Run `python -m experiments.report_gen` from the repository root with Python
3.10+ or use the existing image from PowerShell.

```powershell
docker compose run --rm --no-deps -v "${PWD}/report:/app/report" checks python -m experiments.report_gen
```

The generator replaces the marked tables in [REPORT.md](report/REPORT.md)
and rebuilds `queue.svg`. Update the environment, analysis and conclusions
separately.
