# arXiv Related-Work Summary Harness

A durable agent that searches arXiv for papers relevant to a user's request and
writes a cited literature summary. Temporal manages execution and recovery;
application code implements admission, fair scheduling, event deduplication and
idempotent publication.

## Workflow

```text
user request
    ↓
LLM plans arXiv search queries
    ↓
system searches arXiv
    ↓
LLM reviews the retrieved papers
    ├─ specific evidence gap → narrower arXiv search → LLM review again
    └─ enough evidence, or search budget exhausted
                               ↓
                   system creates an outline
                               ↓
                   LLM writes a cited summary
                               ↓
                   WAITING_EVENT: human decision
                       ├─ approve → save → publish → SUCCEEDED
                       └─ reject  → FAILED
```

The paper reviewer is an LLM, not a person. It uses the retrieved paper text to
decide whether the evidence is useful enough to summarize. It may request a
follow-up search only for a specific missing point. Follow-up search is bounded
by `min(REVIEW_SEARCH_MAX_ROUNDS, max_loop_iterations - 1)`, three queries per
round, the arXiv result cap, `MAX_STEPS`, and the job deadline.

The only human step is approval after the draft summary has been generated. An
empty search, or a search that reaches its limits, still produces a summary that
explicitly states the evidence limitations. Reports distinguish abstract-only
evidence from extracted PDF text. Citations are checked against retrieved paper
IDs, and reference links come from retrieval. Approval/rejection and the test
publication service complete the lifecycle required by
[the assignment](task-long-running-agents-en.md).

## Setup

Requires Python 3.11+ and the Temporal CLI.
Dependencies are pinned in requirements.txt. The measured environment is documented
in [report/REPORT.md](report/REPORT.md).

```sh
make setup
make server
# In two additional terminals:
make worker
make api
```

For real retrieval and generation, copy .env.example to .env and set
LLM_API_KEY, LLM_PROVIDER=deepseek and SEARCH_PROVIDER=arxiv. The model is
deepseek-chat. The .env file takes precedence over ordinary shell configuration.
It is ignored by Git; never publish keys. To run an offline simulator, set
HARNESS_FORCE_MOCK=1 for both worker and API. Experiments set this automatically.

The server listens at localhost:7233; the HTTP API is localhost:8000.
For local `make server` runs, Temporal persists workflow history in
`./data/temporal-dev.db`. The database is ignored by Git; remove it while
Temporal is stopped to start with an empty local history.
The scheduler ID is `scheduler-literature`. Set `SCHEDULER_WORKFLOW_ID` only if
an isolated scheduler is needed for an experiment. Scheduler limits and job
configuration are captured in durable input.

## Docker (single host)

The image is pinned to Python 3.13.5 and installs requirements.txt; the Temporal
server image is pinned to 1.32.2. One command starts the Temporal dev server, the
HTTP API and the worker:

```sh
make docker-up      # docker compose up -d --build (plain docker run if Compose is absent)
curl -X POST http://127.0.0.1:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"alice","idempotency_key":"docker-1","request":"Evaluation methods for retrieval augmented generation"}'
make docker-logs    # follow api + worker + temporal logs
make docker-down    # stop, keeping persisted state
```

If the Docker daemon cannot reach Docker Hub, build from a mirror by overriding the
base images: `PYTHON_IMAGE=<mirror>/library/python:3.13.5-slim-bookworm \
TEMPORAL_IMAGE=<mirror>/temporalio/temporal:1.32.2 make docker-up`.

Ports: API 8000, Temporal gRPC 7233, Temporal UI http://localhost:8233. The API
and worker share the `harness-data` volume (SQLite registry, publication keys,
delivery outbox and report files), so container restarts preserve state; Temporal
history — the authoritative workflow state — lives in the `temporal-data` volume.

The default stack uses deterministic mock adapters (`HARNESS_FORCE_MOCK=1`,
`SEARCH_PROVIDER=mock`). For a real-model run, export `HARNESS_FORCE_MOCK=0`,
`LLM_PROVIDER=deepseek`, `LLM_API_KEY=…` and `SEARCH_PROVIDER=arxiv` before
`make docker-up`. Variables are read from the shell or `.env` and are never baked
into the image; `.env` is excluded from the build context.

Experiments and the integration suite run in a one-off container that starts its
own API and worker and writes artifacts to ./data and ./report:

```sh
make docker-integration
make docker-exp-failures
make docker-exp-events
make docker-exp-load
make docker-exp-validate
make docker-report-gen
```

Changing `MAX_CONCURRENCY`, `MAX_PER_USER` or `QUEUE_LIMIT` in compose only takes
effect for a newly created scheduler: the scheduler captures its limits as durable
workflow input. Run `make docker-reset` (deletes both volumes) or terminate the
`scheduler-literature` workflow afterwards.

## API

Create a job:

```sh
curl -X POST http://127.0.0.1:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"alice","idempotency_key":"review-1","request":"Evaluation methods for retrieval augmented generation","max_loop_iterations":3}'
```

The response contains job_id. Poll GET /jobs/{job_id}; once WAITING_EVENT is
returned, use its pending_approval_id:

```json
{"event_id":"approve-1","event_type":"approval","payload":{"approval_id":"<pending_approval_id>","decision":"approve"}}
```

POST this JSON to /jobs/{job_id}/events. Use decision=reject to reject.
POST /jobs/{job_id}/cancel requests cancellation. GET /jobs lists persisted
metadata; GET /load returns scheduler counters. A successful job's report_path
locates the Markdown report on the shared filesystem.

Each event has event_id, job_id (from the route), event_type, payload and a
server-assigned received_iso. Supported types: approval, cancel, test_event.
Request text is limited to 4000 characters.
An omitted request uses the demo topic “Retrieval augmented generation for question
answering.” Jobs have creation time, tenant_id, deadline, class and explicit limits.

Defaults: 600-second deadline, priority 0, short class, max_loop_iterations=3.
Nonzero priorities are rejected with 422. Malformed inputs also return 422.
Idempotent job creation returns the same logical job; reusing a key with a different
payload returns 409. New accepted jobs return 202; overload returns 429.
Unavailable admission returns 503 so the client can retry with the same key.

## Architecture and guarantees

- **Temporal Workflows:** ResearchJobWorkflow persists phases, results, review
  decisions, approval correlation and deadline. SchedulerWorkflow owns queues,
  admission, global and per-tenant capacity. Completed Activities recorded in
  history are not rerun after worker restart.
- **Activities:** src/activities.py runs LLM/tool calls, writes reports, updates
  the SQLite projection and registers publication. src/literature.py implements
  search planning, relevance review and summary generation; src/agent.py provides
  the arXiv/LLM adapters and test publication service.
- **SQLite:** src/registry.py stores creation keys, status projection, publication
  keys and an event delivery log/outbox. Temporal history is authoritative for
  workflow progress; SQLite and report files must remain accessible to the worker
  and API. Local defaults are under data/.
- **Retries:** at most three Activity attempts, exponential delays of 1, 2, …
  seconds capped at 10 seconds, and a 60-second start-to-close/heartbeat timeout.
  Transport failures, 408/429 and 5xx are transient; other HTTP 4xx are permanent.
  Real-model experiments allow 180 seconds per Activity.
- **Side effects:** publication uses a unique job-based publication_id and atomic
  insertion. A lost acknowledgment can cause another physical call but not a
  second logical publication. LLM calls may repeat and incur additional cost.
  Exactly-once claims apply only to the deduplicated logical publication.
- **Outbox:** registration and delivery-attempt logging are one SQLite transaction.
  Pending external events are retried by a background relay with bounded backoff.
  Physical signal delivery is at-least-once. Conflicting event envelopes receive
  409; identical confirmed redeliveries are deduplicated. Workflow handlers also
  deduplicate in-flight redeliveries.
- **History bounds:** scheduler and job continue-as-new preserve active state,
  completed results and event correlation. MAX_EVENTS_PER_JOB bounds retained event
  state. SQLite retains durable event identities across workflow rollovers.
- **Observability:** correlated logs include job, step, attempt and event;
  state/event logs and measurement JSON/CSV provide audit and experiment evidence.

A failure between workflow state changes and scheduling the next Activity is
recovered from Temporal history. A failure between SQLite event registration and
signaling is recovered by the outbox relay. A creation interrupted between the
registry insert and scheduler submission is recovered by an idempotent client retry.

## States, deadlines and cancellation

States are QUEUED, RUNNING, WAITING_EVENT, SUCCEEDED, FAILED, CANCELLED and
TIMED_OUT. Admission rejection is represented separately as REJECTED.
Rejection of a draft leads to FAILED. Terminal outcomes are immutable.

The first valid approval decision is fixed. A mismatched approval_id or premature
approval is ignored/rejected; a late event cannot change a terminal outcome.
The registry provides durable deduplication for repeated event IDs. A premature
approval (submitted before the job was awaiting approval) is stamped at submission
from the workflow's authoritative state and rejected by the workflow even if an
outbox relay delivers it later — it can never become a valid approval after a
crash/recovery.

At execution boundaries cancellation takes precedence over deadline expiry.
Deadlines include queue time and approval waiting; queued expiry uses a durable
scheduler timer. An in-flight Activity need not be immediately interrupted;
its result is followed by a boundary check before launching new work.
Publication is the point of no return: once its Activity starts, an eventual
successful commit leads to SUCCEEDED even if cancellation/deadline arrives during
that Activity. Truly concurrent events follow
Temporal history ordering and the next boundary; a particular winner is not
promised, but exactly one terminal outcome is.

## Resource control and fairness

Default limits: MAX_CONCURRENCY=4, MAX_PER_USER=2, QUEUE_LIMIT=40, MAX_STEPS=40.
Admission counts all nonterminal jobs, including those waiting for approval.
Waiting releases execution capacity; approval must reacquire a slot.

FIFO selects the oldest eligible job globally. Fair scheduling round-robins across
tenants, oldest first within a tenant, over both new and resumed jobs. Both policies
respect the same capacity limits. All jobs have priority 0.

Scheduling is nonpreemptive at execution-segment boundaries: a long job can occupy
a slot until approval waiting or completion. Short jobs can therefore wait behind
long ones. Admission rejection bounds accepted work under overload; fair scheduling
does not guarantee admission or a fixed waiting-time bound under arbitrary load.

LLM output is capped at 4096 tokens per call. Default arXiv retrieval returns up to
five papers per search; PDF extraction reads up to 30 pages and 20,000 characters
per paper. Follow-up rounds and retry counts bound total work.

## Reproduction and evidence

```sh
make test-unit
make integration-suite    # starts isolated mock API/worker; requires Temporal
make lint
make report               # all simulated experiments, report generation, validation
make exp-real-llm         # separate real arXiv/DeepSeek run; requires API key
make report-gen
make exp-validate
```

Run experiment targets sequentially: they share the local test API port.
Individual targets: exp-failures, exp-events, exp-load, exp-reject, exp-contention,
exp-sustained and exp-sustained-fairness. The load comparison uses three seeds,
three tenants, two classes, and steady/burst/recovery phases with identical
workloads for FIFO and fair. Additional experiments isolate overload rejection
and sustained contention.

[report/REPORT.md](report/REPORT.md) contains environment, measurements and analysis.
Raw JSON/CSV and the complete real-model example are in
[report/measurements/literature_summary](report/measurements/literature_summary).
Simulated and real-model results are reported separately. Tables are generated
from raw files; the validator checks required results and report consistency.

## Limitations

This is a local experimental harness, not a multi-host deployment. SQLite and
report files are shared local storage; machine/storage loss is outside the worker
restart guarantee. The arXiv search is bounded and cannot establish exhaustive
coverage. Missing PDFs degrade to abstracts. Model-produced factual summaries
still require human review even when citations reference valid retrieved IDs.
