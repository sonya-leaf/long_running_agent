import asyncio
import dataclasses
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from weakref import WeakValueDictionary

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles

from src import config, metrics, models
from src.orchestration.client import TemporalClient
from src.storage.registry import JobRegistry

from .schemas import CreateJobRequest, EventRequest

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    cfg = config.SETTINGS
    policy = os.getenv("POLICY", "fair")

    if policy not in {"fifo", "fair"}:
        raise ValueError("POLICY must be fifo or fair")

    tc = TemporalClient(
        cfg.temporal.host,
        cfg.temporal.namespace,
        cfg.temporal.task_queue,
        cfg.temporal.scheduler_workflow_id,
        policy,
        cfg.limits.max_concurrency,
        cfg.limits.max_per_user,
        cfg.limits.queue_limit,
    )

    await tc.connect()
    await tc.ensure_scheduler()

    registry = JobRegistry()

    app.state.registry, app.state.temporal = registry, tc
    app.state.deliveries = WeakValueDictionary()

    # Reserve scheduler capacity for pending decision queries.
    app.state.admissions = asyncio.Semaphore(8)
    app.state.creations = WeakValueDictionary()
    relay = asyncio.create_task(_outbox_relay(tc, registry, app.state.deliveries))
    submissions = asyncio.create_task(
        _submission_relay(tc, registry, app.state.creations)
    )

    try:
        yield
    finally:
        relay.cancel()
        submissions.cancel()

        with suppress(asyncio.CancelledError):
            await submissions

        with suppress(asyncio.CancelledError):
            await relay

        registry.close()


app = FastAPI(title="Research Agent Harness", lifespan=lifespan)


STATIC_DIR = Path(__file__).resolve().parents[1] / "static"
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/", include_in_schema=False)
async def dashboard():
    return FileResponse(STATIC_DIR / "index.html")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _spec_from_row(row: dict) -> models.JobSpec:
    if row.get("spec_json"):
        return models.as_obj(json.loads(row["spec_json"]), models.JobSpec)

    return models.JobSpec(
        job_id=row["job_id"],
        tenant_id=row["tenant_id"],
        job_class=row["job_class"],
        priority=row["priority"],
        deadline_iso=row["deadline_iso"],
        created_iso=row["created_iso"],
    )


def _payload_matches(spec: models.JobSpec, req: CreateJobRequest) -> bool:
    """Return whether an idempotent retry has the original payload."""

    requested = spec.requested_deadline_iso

    if requested is None:
        requested = spec.deadline_iso if req.deadline_iso else ""

    return (
        spec.tenant_id == req.tenant_id
        and spec.request == req.request
        and spec.priority == req.priority
        and spec.job_class == req.job_class
        and spec.max_loop_iterations == req.max_loop_iterations
        and spec.deadline_seconds == req.deadline_seconds
        and requested == req.deadline_iso
    )


def _new_spec(req: CreateJobRequest) -> models.JobSpec:
    now = datetime.now(timezone.utc)

    if req.deadline_iso:
        deadline = req.deadline_iso

        if datetime.fromisoformat(deadline) <= now:
            raise HTTPException(422, "deadline_iso must be in the future")

    else:
        seconds = (
            req.deadline_seconds or config.SETTINGS.limits.default_deadline_seconds
        )

        deadline = (now + timedelta(seconds=seconds)).isoformat()

    return models.JobSpec(
        job_id="job-" + uuid.uuid4().hex,
        tenant_id=req.tenant_id,
        request=req.request,
        priority=req.priority,
        job_class=req.job_class,
        deadline_iso=deadline,
        created_iso=now.isoformat(),
        deadline_seconds=req.deadline_seconds,
        requested_deadline_iso=req.deadline_iso,
        max_loop_iterations=req.max_loop_iterations,
    )


@app.post("/jobs", status_code=202, responses={200: {}, 409: {}, 429: {}, 503: {}})
async def create_job(req: CreateJobRequest):
    """Submit once per key. A retry resolves interrupted admission."""

    key = req.idempotency_key or str(uuid.uuid4())

    async with app.state.creations.setdefault(key, asyncio.Lock()):
        async with app.state.admissions:
            return await _admit(req, key)


def _replay(row: dict) -> JSONResponse:
    return JSONResponse(
        content={
            "job_id": row["job_id"],
            "state": row["status"],
            "idempotent_replay": True,
            "terminal": True,
        }
    )


async def _admit(req: CreateJobRequest, key: str) -> JSONResponse:
    registry, tc = app.state.registry, app.state.temporal

    existing = registry.get_by_idempotency_key(key)

    if existing is None:
        spec = _new_spec(req)

        _, _, existing = registry.create_or_get(key, dataclasses.asdict(spec))

    if existing:
        spec = _spec_from_row(existing)

        if not _payload_matches(spec, req):
            raise HTTPException(
                409, "idempotency_key already used with a different payload"
            )

        if existing["status"] in models.CLOSED_STATES:
            return _replay(existing)

    job_id = spec.job_id

    try:
        # Admission may span a scheduler rollover.
        async with asyncio.timeout(30):
            admission = await tc.get_admission(job_id) if existing else "pending"

            if admission == "pending":
                current = registry.get(job_id)

                if current["status"] in models.CLOSED_STATES:
                    return _replay(current)

                if current["status"] == models.JobState.QUEUED:
                    await tc.submit_job(spec)
                    registry.confirm_submission(job_id)

                    admission = await _await_admission(tc, registry, job_id)
                else:
                    admission = "admitted"
            elif existing:
                registry.confirm_submission(job_id)
    except Exception:
        logger.exception("Admission unavailable for job %s", job_id)

        return JSONResponse(
            status_code=503,
            content={
                "detail": "Retry with the same idempotency_key",
                "job_id": job_id,
                "idempotency_key": key,
            },
        )

    if admission == "rejected":
        registry.update_status(job_id, models.REJECTED_STATE, "queue limit exceeded")

        return JSONResponse(
            status_code=429,
            content={
                "error": "queue_limit_exceeded",
                "job_id": job_id,
                "admitted": False,
                "state": models.REJECTED_STATE,
                "idempotent_replay": bool(existing),
            },
        )

    return JSONResponse(
        status_code=200 if existing else 202,
        content={
            "job_id": job_id,
            "state": registry.get(job_id)["status"],
            "idempotency_key": key,
            "admission": admission,
            "idempotent_replay": bool(existing),
        },
    )


async def _await_admission(
    tc: TemporalClient, registry: JobRegistry, job_id: str
) -> str:
    while True:
        admission = await tc.get_admission(job_id)

        if admission != "pending":
            return admission

        # Only the API can create a QUEUED row before admission.
        state = registry.get(job_id)["status"]

        if state != models.JobState.QUEUED:
            return "rejected" if state == models.REJECTED_STATE else "admitted"

        await asyncio.sleep(0.05)


def _merge_status(status: dict, row: dict) -> dict:
    """The workflow owns progress and SQLite owns observed timestamps."""

    merged = dict(status)

    for key in ("created_iso", "started_iso", "completed_iso", "deadline_iso"):
        merged[key] = row.get(key) or status.get(key) or ""

    merged["job_class"] = row.get("job_class") or status.get("job_class")
    merged["priority"] = row.get("priority", status.get("priority", 0))

    return merged


@app.get("/jobs/{job_id}")
async def get_job(job_id: str):
    registry = app.state.registry

    row = registry.get(job_id)

    if not row:
        raise HTTPException(404, "job not found")

    if row["status"] in models.CLOSED_STATES:
        view = registry.job_view(job_id)

        if view:
            return _merge_status(view["details"], row)

        if row["status"] == models.REJECTED_STATE:
            return _row_to_status(row)

    status = await app.state.temporal.get_job_status(job_id)

    if status:
        return _merge_status(status, row)

    # A worker may have disappeared while the live query was in flight.
    row = registry.get(job_id)
    view = registry.job_view(job_id)

    if view:
        return {**_merge_status(view["details"], row), "status_source": "snapshot"}

    return _row_to_status(row)


@app.get("/jobs/{job_id}/report", response_class=PlainTextResponse)
async def read_report(job_id: str):
    """Read the exact Markdown draft, or the committed copy after publication."""

    row = app.state.registry.get(job_id)

    if not row:
        raise HTTPException(404, "job not found")

    content = app.state.registry.get_publication(job_id)

    if content is None and row["status"] == models.JobState.WAITING_EVENT:
        view = app.state.registry.job_view(job_id)

        if view:
            content = view["draft"]

    if content is None and row["status"] in {
        models.JobState.RUNNING,
        models.JobState.WAITING_EVENT,
    }:
        try:
            content = await app.state.temporal.get_report(job_id)
        except Exception as exc:
            raise HTTPException(503, "Draft temporarily unavailable") from exc

    if not content:
        raise HTTPException(409, "no draft or publication available")

    return content


@app.get("/jobs/{job_id}/activity")
async def job_activity(job_id: str, limit: int = Query(20, ge=1, le=100)):
    """List recent event attempts and work recorded on disk, newest first."""

    registry = app.state.registry

    if registry.get(job_id) is None:
        raise HTTPException(404, "job not found")

    return registry.activity_summary(job_id, limit)


@app.get("/jobs")
async def list_jobs():
    rows = app.state.registry.list_all()

    for row in rows:
        row["request"] = _spec_from_row(row).request
        row.pop("spec_json", None)

    return rows


@app.post("/jobs/{job_id}/events")
async def submit_event(job_id: str, req: EventRequest):
    # Coalesce concurrent HTTP retries before the durable deduplication.
    async with app.state.deliveries.setdefault(req.event_id, asyncio.Lock()):
        return await _register_and_deliver(job_id, req)


async def _register_and_deliver(job_id: str, req: EventRequest):
    registry, tc = app.state.registry, app.state.temporal
    event = models.ExternalEvent(
        event_id=req.event_id,
        job_id=job_id,
        event_type=req.event_type,
        payload=req.payload,
        received_iso=_now_iso(),
    )

    row = registry.get(job_id)

    if row is None:
        raise HTTPException(404, "job not found")

    state = row["status"]

    if event.event_type == models.EventType.APPROVAL.value:
        # Freeze approval eligibility at first receipt, even during an outage.
        event.awaiting_approval = state == models.JobState.WAITING_EVENT

        # A live query can observe dispatch before the first SQLite write.
        if state in (models.JobState.QUEUED, models.JobState.RUNNING):
            status = await tc.get_job_status(job_id)

            if status:
                state = status["state"]
                event.awaiting_approval = bool(status.get("awaiting_approval"))

    tenant = row["tenant_id"]

    # A crash must never put a rejected event into the outbox.
    local = None

    if state in models.CLOSED_STATES:
        local = "ignored_terminal"
    elif (
        state == models.JobState.QUEUED and event.event_type != models.EventType.CANCEL
    ):
        local = "invalid_state_queued"

    status, delivery_id, prev_outcome, eff_awaiting = registry.register_event(
        event.event_id,
        job_id,
        event.event_type,
        req.payload,
        event.received_iso,
        event.awaiting_approval,
        initial_outcome=local or "delivering",
    )

    event.awaiting_approval = eff_awaiting
    code = 200

    if status.startswith("conflict"):
        outcome, code = status, 409
    elif status == "redelivery" and prev_outcome != "delivering":
        outcome = "deduplicated"
    elif local:
        outcome = local
        code = 409 if local == "invalid_state_queued" else 200
    else:
        try:
            outcome = await _deliver(tc, event)
        except Exception as exc:
            logger.exception("Outbox pending for %s", event.event_id)
            _structured_event("delivery_pending", event, tenant, state)

            raise HTTPException(
                503, "Delivery pending. Retry with the same event_id"
            ) from exc

        if outcome is None:
            # A missing workflow may still be starting.
            current = registry.get(job_id)["status"]

            if current not in models.CLOSED_STATES:
                _structured_event("delivery_pending", event, tenant, state)

                raise HTTPException(
                    503, "Delivery pending. Retry with the same event_id"
                )

            outcome = "ignored_terminal"

    if delivery_id is not None:
        registry.update_delivery_outcome(delivery_id, outcome)

    _structured_event(outcome, event, tenant, state)

    body = {
        "job_id": job_id,
        "event_id": event.event_id,
        "outcome": outcome,
        "state": state,
    }

    if outcome == "invalid_state_queued":
        body.update(outcome="invalid_state", reason="job_queued")

    return JSONResponse(status_code=code, content=body)


async def _deliver(tc: TemporalClient, event: models.ExternalEvent) -> str | None:
    """A signal acknowledged by Temporal is durable even before execution."""

    cancelling = event.event_type == models.EventType.CANCEL

    if cancelling:
        await tc.cancel_queued(event.job_id)

    if not await tc.try_signal(event.job_id, event):
        return "cancelled_while_queued" if cancelling else None

    outcome = await _confirm_event(event.job_id, event.event_id, tc)

    return outcome or ("cancel_requested" if cancelling else "delivered")


async def _confirm_event(
    job_id: str, event_id: str, tc: TemporalClient, timeout_s: float = 1.5
):
    """Wait briefly for processing after Temporal accepts the signal."""

    loop = asyncio.get_event_loop()

    dl = loop.time() + timeout_s

    while loop.time() < dl:
        res = await tc.get_event_result(job_id, event_id)

        if res and res.get("outcome"):
            return res["outcome"]

        await asyncio.sleep(0.05)

    return None


def _structured_event(
    outcome: str, event: models.ExternalEvent, tenant: str, state_before: str
) -> None:
    metrics.structured_log(
        kind="event",
        event_id=event.event_id,
        job_id=event.job_id,
        tenant_id=tenant,
        event_type=event.event_type,
        approval_id=(event.payload or {}).get("approval_id"),
        outcome=outcome,
        state_before=state_before,
    )


@app.post("/jobs/{job_id}/cancel")
async def cancel_job(job_id: str):
    return await submit_event(
        job_id,
        EventRequest(
            event_id="cancel-" + uuid.uuid4().hex,
            event_type=models.EventType.CANCEL.value,
            payload={},
        ),
    )


@app.get("/load")
async def load():
    snap = await app.state.temporal.scheduler_load()

    if snap is None:
        raise HTTPException(404, "scheduler not running")

    return {
        **snap,
        "llm_provider": config.SETTINGS.llm_provider,
        "search_provider": config.SETTINGS.search_provider,
    }


def _row_to_status(row: dict) -> dict:
    return {
        "job_id": row["job_id"],
        "tenant_id": row["tenant_id"],
        "state": row["status"],
        "error": row.get("error") or "",
        "created_iso": row.get("created_iso") or "",
        "started_iso": row.get("started_iso") or "",
        "completed_iso": row.get("completed_iso") or "",
        "deadline_iso": row.get("deadline_iso") or "",
        "job_class": row.get("job_class"),
        "priority": row.get("priority"),
    }


async def _recover_submissions(
    tc: TemporalClient, registry: JobRegistry, locks
) -> None:
    """Resolve the crash window between the local commit and Temporal Signal."""

    for row in registry.pending_submissions():
        lock = locks.setdefault(row["idempotency_key"], asyncio.Lock())

        if lock.locked():
            continue

        job_id = row["job_id"]

        try:
            async with lock, asyncio.timeout(12):
                admission = await tc.get_admission(job_id)
                current = registry.get(job_id)

                if (
                    admission == "pending"
                    and current["status"] == models.JobState.QUEUED
                ):
                    await tc.submit_job(_spec_from_row(current))

                registry.confirm_submission(job_id)
                logger.info("Recovered interrupted admission for %s", job_id)
        except Exception:
            logger.warning("Will retry admission for %s", job_id, exc_info=True)


async def _submission_relay(tc: TemporalClient, registry: JobRegistry, locks) -> None:
    while True:
        try:
            await _recover_submissions(tc, registry, locks)
        except Exception:
            logger.warning("Will retry interrupted submissions", exc_info=True)

        await asyncio.sleep(2)


async def _relay_once(
    tc: TemporalClient, registry: JobRegistry, deliveries=None
) -> bool:
    """Return whether this pass confirmed any pending deliveries."""

    progressed = False

    for job_id, scheduler_id in registry.pending_completions():
        try:
            await tc.notify_completion(job_id, scheduler_id)
        except Exception as exc:
            logger.warning(
                "Will retry job_done for %s on %s: %s", job_id, scheduler_id, exc
            )
            continue

        registry.confirm_completion(job_id)
        progressed = True

    for d in registry.pending_deliveries():
        if deliveries is not None and d["event_id"] in deliveries:
            continue

        ev = models.ExternalEvent(
            event_id=d["event_id"],
            job_id=d["job_id"],
            event_type=d["event_type"],
            payload=json.loads(d["payload"]) if d.get("payload") else {},
            received_iso=d["received_iso"],
            awaiting_approval=None
            if d.get("awaiting_approval") is None
            else bool(d["awaiting_approval"]),
        )
        row = registry.get(d["job_id"])

        if row is None or row["status"] in models.CLOSED_STATES:
            registry.update_delivery_outcome(d["id"], "ignored_terminal")

            if row:
                _structured_event(
                    "ignored_terminal", ev, row["tenant_id"], row["status"]
                )

            progressed = True

            continue

        try:
            outcome = await _deliver(tc, ev)
        except Exception:
            logger.warning("Retrying event %s later", ev.event_id, exc_info=True)
            continue

        if outcome is None:
            continue

        registry.update_delivery_outcome(d["id"], outcome)
        _structured_event(outcome, ev, row["tenant_id"], row["status"])

        progressed = True

    return progressed


async def _outbox_relay(tc: TemporalClient, registry: JobRegistry, deliveries) -> None:
    """One event loop owns the SDK client, HTTP requests and relay."""

    backoff = 1

    while True:
        try:
            progressed = await _relay_once(tc, registry, deliveries)
        except Exception:
            logger.exception("Outbox iteration failed")

            progressed = False

        backoff = 1 if progressed else min(5, backoff * 2)

        await asyncio.sleep(backoff)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=os.getenv("HARNESS_API_HOST", "127.0.0.1"),
        port=config.SETTINGS.api_port,
    )
