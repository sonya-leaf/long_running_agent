# Fieldnotes

A local workspace for **long-running literature reviews**. Submit a research
question, inspect the draft, then approve, reject or cancel. Temporal keeps
progress across worker restarts. A local publication service registers each
approved report under a unique ID.

[Evaluation and charts](report/REPORT.md) · [Raw measurements](report/measurements/literature_summary/) · [Published example](report/measurements/literature_summary/example_summary.md) · [Assignment](task-long-running-agents-en.md)

## Run locally

Use macOS or Linux with Make, Python 3.13 (tested with 3.13.5) and
[Temporal CLI](https://docs.temporal.io/cli/setup-cli) on your PATH.
On macOS, `brew install temporal` installs the CLI. The simulator runs without an API key.

```sh
python3 --version
temporal --version
make setup
make dev
```

Open [Fieldnotes](http://127.0.0.1:8000) in a browser. In VS Code you can
also paste the same URL into **Simple Browser: Show**. Use **Use example
question** → **Start review**. When the draft appears, read it and choose
**Approve & publish**. Download the Markdown file. Start a second review
to try **Reject draft** or **Cancel job**. The counters above the list show
when approval releases a slot. The URL fragment keeps the job selected on reload.

- Press **Ctrl+Enter** or **⌘+Enter** in the question field to submit.
  The tab keeps an unfinished form and its request key in session storage.
  Reload and resubmit unchanged after a lost response. An edit creates a
  fresh key. **Clear form** or a successful submission clears the saved form.
  With storage disabled the form only survives while the page is open.
- **Next draft** opens another waiting job with the earliest deadline.
  The countdown uses the browser clock. Temporal enforces the deadline.
  Press **/** to search when focus is outside a form field.
- Switch between **Markdown** and **Preview**. Open **Sources and evidence**
  to see why papers were included and whether the agent used PDF excerpts
  or abstracts. Follow arXiv citations to inspect the original papers.
- **Copy** copies the exact Markdown. If clipboard access is blocked, the
  page selects the Markdown for manual copying.
- Use **Job activity** for timestamps, time per attempt and event deliveries.
  Bars compare each duration with the longest of the displayed attempts.
  Search by question, tenant or job ID. Combine search with the status filter.
- **Reuse question** fills in the original question, tenant and class for a
  new submission. Review the default deadline before submitting.
- A declined draft appears as **Draft rejected** with API state `FAILED`.
  **Over capacity** means `REJECTED` at admission, before execution.

| Local service | Where to look |
| --- | --- |
| Dashboard | [127.0.0.1:8000](http://127.0.0.1:8000/) |
| API explorer | [Swagger UI](http://127.0.0.1:8000/docs) |
| Workflow histories | [Temporal UI](http://127.0.0.1:8233/) |
| Temporal gRPC | `127.0.0.1:7233` |

Ctrl+C stops all three services. Restart `make dev` to reopen the same
workspace in `data/dev/`. The launcher forces mock adapters even with a
configured `.env`. For busy ports, use
`.venv/bin/python -m src.dev --port 8010 --temporal-port 7240`. The Temporal
UI uses the chosen Temporal port plus 1000. Add `--workspace sandbox` to
use a separate persistent directory at `data/workspace-sandbox/`.

### Try it from a terminal

Stop `make dev` first. Each command runs one simulated review, checks its
final state and shuts down the stack. The demo has its own files in `data/demo/`.

```sh
make demo
make demo DECISION=reject
make demo DECISION=cancel
```

### Use the terminal client with a running API

Keep `make dev` running in one terminal. The client in [src/cli.py](src/cli.py)
uses loopback and reads `HARNESS_API_PORT`, defaulting to 8000. In another
terminal, run the following commands at the project root.

```sh
job=$(.venv/bin/python -m src.cli submit "How is citation quality evaluated?" --key demo-1)
.venv/bin/python -m src.cli status "$job" --wait 60
.venv/bin/python -m src.cli report "$job"
```

Read the draft. To publish it, copy the approval ID from `status` into
the command below. Substitute `reject` for `approve` to decline the draft.
An event acknowledgment may precede completion. Check the final state.

```sh
.venv/bin/python -m src.cli approve "$job" "<approval-id>" --event-id decision-demo-1
.venv/bin/python -m src.cli status "$job" --wait 60
.venv/bin/python -m src.cli activity "$job"
```

- `submit` prints just the job ID for shell scripts. Repeating the same key
  returns the original job. Choose fresh keys for a second review.
- `status --wait` polls until human input is needed or the job closes.
  The wait limit is local to the client and does not cancel the job.
- `.venv/bin/python -m src.cli cancel "$job"` requests cancellation.
- `.venv/bin/python -m src.cli --json list` lists jobs, newest first.
  `--json` and `--port` go before the command. See `--help` for all options.
- Redirect the output of `report` to save Markdown. Errors go to stderr
  and return a nonzero exit code. For a lost response, reuse the printed
  key or event ID with the original arguments.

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
| Delivery | [FastAPI](src/api/server.py) commits the envelope and a pending delivery together before signaling. A background relay retries pending deliveries after startup and on a 1–5 s backoff. Signal delivery is at least once. |
| Side effects | [ReportStore](src/agent/publication.py) replaces a job-specific file atomically. The publication receiver commits one row per job-derived publication ID and returns it on replay. The guarantee covers that single logical registration. |
| Review access | SQLite stores a copy of the draft, correlation and evidence in the same transaction as the waiting state. If a live query fails, `status_source` is `snapshot` and the dashboard shows a read-only draft. Leaving the wait removes the temporary copy. Terminal projections preserve the final status and evidence. |
| Observability | `structured.log` contains JSON lines for transitions, events and attempts. `correlated.log` records physical step starts before fault injection. Join on `job_id`, then inspect `step`, `attempt` and `event_id`. |

### Workflow

1. Plan queries from the request and retrieve papers. The live tool reads
   arXiv abstracts and bounded PDF text when available.
2. Review evidence. The model can ask for narrower searches or move on.
   A depleted budget produces a limited-evidence review. The workflow retains
   queries, papers, per-paper notes and the reason for the decision.
3. Build an outline and draft. A live summary must cite retrieved IDs. The
   full draft is available for human review.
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
  decision fixes the approval. Cancellation can still stop the job before
  publication. Once publication starts, success wins over a later cancellation
  or deadline. There is no automatic compensation for a committed publication.

### Resource control and fairness

The scheduler reserves capacity for one sequential execution segment per
job. Approval releases both global and tenant slots. After approval a
continuation competes for a slot alongside new jobs. `/load` counts it as
queued while the job itself has left the approval state. A resumed job
retains its original age. If several jobs arrive in the same workflow tick,
new schedulers use recorded Signal order to break ties. Schedulers created
before this change retain the former ID ordering to keep replay stable.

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

With `make dev` running, submit a job from a second shell.

```sh
curl -sS http://127.0.0.1:8000/jobs -H 'Content-Type: application/json' \
  -d '{"tenant_id":"alice","idempotency_key":"example-1","request":"How is RAG evaluated?","job_class":"short","deadline_seconds":600}'
```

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

```sh
make check          # Ruff, offline tests and validation of the committed evidence
make server         # Keep this terminal running for integration and experiments
```

In a second terminal, with the API port free, choose the checks you need.

```sh
make integration-suite
make exp-failures
make exp-events
make exp-load
make exp-reject
make exp-contention
make exp-sustained
make exp-sustained-fairness
make report-gen exp-validate
```

`make test` combines offline and integration tests. `make report` reruns all
seven simulated experiment targets, regenerates the tables and chart, and
validates them. Allow tens of minutes on a laptop. Simulations replace the
tracked measurements. Review the diff and the interpretation after a new run.
`make report-gen` only rebuilds the presentation. `make exp-validate` checks
individual CSV rows, limits, outcomes, distributions and generated content.

Each integration or experiment runner starts its own API and worker with
a unique task queue, scheduler and registry. A different API port can be
selected with `HARNESS_API_PORT=9000 make integration-suite`. Override
`TEMPORAL_HOST` for a separate server. Run experiments sequentially.
A plain `pytest` skips the live suite to protect the open workspace.
For a smaller exploratory run, use
`.venv/bin/python -m experiments.run_load --policy fair --seeds 7`.
Nondefault seeds or a single policy write to `data/load/manual/`. Use
`--output-dir` to choose another folder. A failed simulation leaves
the previous batch in place.

## Live adapters

Use a private `.env` based on [the template](.env.example). Exported shell
variables take precedence. Leave credentials out of Git. A live run sends
queries to arXiv and evidence to the configured model endpoint and can
incur charges.

For one reference review, start `make server`, provide `LLM_API_KEY` and
run `make exp-real-llm` in another terminal. It starts an isolated API on
port 8001 and asks how researchers evaluate retrieval-augmented generation.
Set `LITERATURE_REQUEST` to change the question. The job allows two searches
with up to three papers each and two attempts per step.

The runner approves the draft automatically, checks that the saved file and
published copy match it, and verifies a single registration. A successful
run replaces the [example](report/measurements/literature_summary/example_summary.md)
and [measurements](report/measurements/literature_summary/real_llm_results.json),
then regenerates and validates the report. The console prints the path to
the private run logs. Use `make exp-validate` to repeat the checks offline.

If a trusted organization-specific CA lacks an Authority Key Identifier,
Python 3.13 may reject the certificate profile. Prefer updating the CA.
For compatible legacy chains, `HARNESS_LEGACY_CA=1 make exp-real-llm`
uses the earlier certificate profile rules for outbound requests. The
configured trust store and hostname checks remain in use. The setting is
off by default.

For interactive live reviews set `HARNESS_FORCE_MOCK=0`,
`LLM_PROVIDER=deepseek` and `SEARCH_PROVIDER=arxiv` in `.env`.
Start `make server`, `make worker` and `make api` in separate terminals.
This split stack uses `data/`. Budget time for retrieval and model calls,
for example `ACTIVITY_START_TO_CLOSE=180`. The scheduler captures limits
when created. Use a new `SCHEDULER_WORKFLOW_ID` and `TEMPORAL_TASK_QUEUE`
for an independent configuration after draining previous work.

## Docker on another machine

Use a Linux container engine and recent Docker Compose v2. The image
contains the Python app, dashboard, tests and experiment runners. Compose
starts Temporal with file-backed history and shares the application volume
between the API and worker. Published ports are bound to loopback.

```sh
make docker-config
HARNESS_FORCE_MOCK=1 make docker-up
make docker-ps
make docker-test
make docker-integration
make docker-exp-validate
make docker-down
```

Visit the same local dashboard after `docker-up`. `make docker-logs` follows
the services. `make docker-report` reruns simulations with a bind mount
for `report/` and scratch files in `data/docker/`. `make docker-down`
retains both named volumes. **`make docker-reset` deletes both volumes.**

[The launcher](scripts/docker_stack.sh) also supports plain Docker when
Compose is absent. Skip `docker-config` in that case and export settings
in the shell. Only the worker receives `LLM_API_KEY`. The Temporal image
uses the [CLI image tags](https://hub.docker.com/r/temporalio/temporal/tags)
and the [image's home directory](https://raw.githubusercontent.com/temporalio/cli/main/Dockerfile)
for its database.

## Developer notes

| Where to work | What lives there |
| --- | --- |
| [Agent](src/agent/) | [Review decisions](src/agent/literature.py), [model adapters](src/agent/llm.py), [search and PDF extraction](src/agent/search.py), [HTTP policy](src/agent/transport.py) and [publication](src/agent/publication.py). |
| [API](src/api/) | [Endpoints and delivery retries](src/api/server.py), [request schemas](src/api/schemas.py) and the [HTTP client](src/api/client.py) used by the CLI and experiments. |
| [Orchestration](src/orchestration/) | [One review](src/orchestration/job.py), [scheduling](src/orchestration/scheduler.py), [retry policy](src/orchestration/execution.py), [activities](src/orchestration/activities.py), [worker](src/orchestration/worker.py) and [Temporal client](src/orchestration/client.py). |
| [Storage](src/storage/registry.py) | SQLite tables and transactions for job identities, the outbox, snapshots, activity history and publication. |
| [Shared types](src/models.py) and [settings](src/config.py) | Workflow inputs and saved state, runtime defaults and environment overrides. |
| [Tests](tests/) | [Unit tests](tests/unit/) run offline. [Integration tests](tests/integration/) use the isolated stack started by `make integration-suite`. |

For a focused check, run `.venv/bin/python -m pytest -q tests/unit/test_scheduler.py`.
With `make server` running, use
`.venv/bin/python -m tests.run_integration_suite -k test_events`
to check event delivery. Run `make format` and `make check` before committing.

- [Static UI files](src/static/) are served directly by FastAPI. Refresh
  the page after editing them. There is no frontend build step.
- If a service fails to start, check port conflicts and the workspace's
  `temporal.log`, `api.log` and `worker.log`. Keep the matching Temporal
  database, registry and reports together. `make clean` only removes caches.
- This is a single-host teaching system. The tenant field controls scheduling.
  It provides no authentication or access control. Use a trusted local machine.
  High availability, migration of arbitrary old workflow histories and
  deployment to an untrusted network are outside the demonstrated guarantees.
