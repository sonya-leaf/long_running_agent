import asyncio
import dataclasses
import json
import os
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from . import config, metrics, models
from .registry import JobRegistry
from .temporal_client import TemporalClient

app = FastAPI(title="Research Agent Harness")

# App-global state, set in create_app() before the server starts serving.
_registry: JobRegistry | None = None
_tc: TemporalClient | None = None
_default_deadline_s: int = 600


class CreateJobRequest(BaseModel):
    model_config = ConfigDict(json_schema_extra={
        "example": {
            "tenant_id": "alice",
            "idempotency_key": "review-1",
            "request": "Evaluation methods for retrieval augmented generation",
            "max_loop_iterations": 3,
        }
    })

    idempotency_key: str = ""
    tenant_id: str
    request: str = Field(default="", max_length=4000)
    priority: int = 0
    job_class: str = "short"
    deadline_seconds: int = 0  # 0 => default
    deadline_iso: str = ""
    max_loop_iterations: int = 3

    @field_validator("tenant_id")
    @classmethod
    def _tenant_not_empty(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("tenant_id must not be empty")
        return v.strip()

    @field_validator("job_class")
    @classmethod
    def _valid_job_class(cls, v: str) -> str:
        if v not in (models.JobClass.SHORT.value, models.JobClass.LONG.value):
            raise ValueError("job_class must be 'short' or 'long'")
        return v

    @field_validator("max_loop_iterations")
    @classmethod
    def _loop_range(cls, v: int) -> int:
        if v < 1:
            raise ValueError("max_loop_iterations must be >= 1")
        if v > 20:
            raise ValueError("max_loop_iterations too large (max 20)")
        return v

    @field_validator("priority")
    @classmethod
    def _priority_only_zero(cls, v: int) -> int:
        # Reject unsupported priorities instead of silently ignoring them.
        if v != 0:
            raise ValueError(
                "priority must be 0 (higher-priority scheduling is not implemented; rejected rather than silently ignored)")
        return v

    @field_validator("deadline_iso")
    @classmethod
    def _valid_deadline(cls, v: str) -> str:
        if not v:
            return v
        try:
            dt = datetime.fromisoformat(v)
        except ValueError:
            raise ValueError("deadline_iso must be ISO-8601")
        if dt.tzinfo is None:
            raise ValueError("deadline_iso must be timezone-aware")
        if dt <= datetime.now(timezone.utc):
            raise ValueError("deadline_iso must be in the future")
        return v

    @field_validator("deadline_seconds")
    @classmethod
    def _deadline_seconds_nonneg(cls, v: int) -> int:
        if v < 0:
            raise ValueError("deadline_seconds must be >= 0")
        return v


class EventRequest(BaseModel):
    model_config = ConfigDict(json_schema_extra={
        "example": {
            "event_id": "approve-1",
            "event_type": "approval",
            "payload": {
                "approval_id": "<pending_approval_id>",
                "decision": "approve",
            },
        }
    })

    event_id: str
    event_type: str
    payload: dict = Field(default_factory=dict)

    @field_validator("event_type")
    @classmethod
    def _valid_event_type(cls, v: str) -> str:
        allowed = {models.EventType.APPROVAL.value,
                   models.EventType.CANCEL.value, models.EventType.TEST_EVENT.value}
        if v not in allowed:
            raise ValueError(f"event_type must be one of {sorted(allowed)}")
        return v

    @model_validator(mode="after")
    def _valid_approval_payload(self):
        if self.event_type == models.EventType.APPROVAL.value:
            if self.payload.get("decision") not in ("approve", "reject"):
                raise ValueError("approval decision must be 'approve' or 'reject'")
            if not self.payload.get("approval_id"):
                raise ValueError("approval requires approval_id")
        return self


def create_app(registry: JobRegistry, tc: TemporalClient, default_deadline_s: int):
    global _registry, _tc, _default_deadline_s
    _registry, _tc, _default_deadline_s = registry, tc, default_deadline_s
    return app


def _require_app():
    assert _registry is not None and _tc is not None, "app not configured (create_app not called)"
    return _registry, _tc


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _spec_from_row(row: dict) -> models.JobSpec:
    if row.get("spec_json"):
        return models.as_obj(json.loads(row["spec_json"]), models.JobSpec)
    return models.JobSpec(
        job_id=row["job_id"], tenant_id=row["tenant_id"], job_class=row["job_class"],
        priority=row["priority"], deadline_iso=row["deadline_iso"],
        created_iso=row["created_iso"],
    )


# Replayed requests must not restart terminal or rejected jobs.
_TERMINAL_OR_REJECTED = {s.value for s in models.TERMINAL_STATES} | {
    models.REJECTED_STATE}


def _payload_matches(spec: models.JobSpec, req: CreateJobRequest) -> bool:
    """Return whether an idempotent retry has the original payload."""
    if spec.tenant_id != req.tenant_id:
        return False
    if spec.request != req.request:
        return False
    if spec.priority != req.priority:
        return False
    if spec.job_class != req.job_class:
        return False
    if spec.max_loop_iterations != req.max_loop_iterations:
        return False
    if spec.deadline_seconds != req.deadline_seconds:
        return False
    if req.deadline_iso and spec.deadline_iso and spec.deadline_iso != req.deadline_iso:
        return False
    return True


@app.post("/jobs")
async def create_job(req: CreateJobRequest):
    _require_app()
    key = req.idempotency_key or str(uuid.uuid4())
    existing = _registry.get_by_idempotency_key(key)
    if existing:
        # One idempotency key identifies one payload and job.
        spec = _spec_from_row(existing)
        if not _payload_matches(spec, req):
            # Same key but a different payload: reject, never create a second job.
            raise HTTPException(
                409, "idempotency_key already used with a different payload")
        if existing["status"] in _TERMINAL_OR_REJECTED:
            # A terminal or rejected job must NEVER be re-run by a repeat POST.
            # Return the existing (terminal) job without touching the scheduler.
            return JSONResponse(status_code=200, content={
                "job_id": existing["job_id"], "state": existing["status"],
                "idempotent_replay": True, "terminal": True,
            })
        # Active, non-terminal job (possibly a crash between the SQLite insert and
        # the scheduler submit): re-submit idempotently to recover.
        try:
            await _tc.submit_job(spec)
        except Exception as e:
            raise HTTPException(503, f"scheduler unavailable: {e}")
        # Use the scheduler's durable admission result, not the registry projection.
        adm = await _tc.get_admission(existing["job_id"])
        if adm == "rejected":
            return JSONResponse(status_code=429, content={
                "job_id": existing["job_id"], "state": models.REJECTED_STATE, "admitted": False,
                "idempotent_replay": True, "admission": "rejected",
            })
        return JSONResponse(status_code=200, content={
            "job_id": existing["job_id"], "state": existing["status"],
            "idempotent_replay": True, "admission": adm,
        })

    # Wait for the scheduler's durable admission decision.
    job_id = "job-" + uuid.uuid4().hex[:12]
    created = _now_iso()
    if req.deadline_iso:
        deadline_iso = req.deadline_iso
    else:
        ds = req.deadline_seconds or _default_deadline_s
        deadline_iso = (datetime.now(timezone.utc) + timedelta(seconds=ds)).isoformat()

    spec = models.JobSpec(
        job_id=job_id,
        tenant_id=req.tenant_id,
        request=req.request,
        priority=req.priority,
        job_class=req.job_class,
        deadline_iso=deadline_iso,
        deadline_seconds=req.deadline_seconds,
        max_loop_iterations=req.max_loop_iterations,
        created_iso=created,
    )
    job_id, inserted, winner_row = _registry.create_or_get(
        key, dataclasses.asdict(spec))
    if not inserted:
        # Another request won the insert; compare against its canonical payload.
        spec = _spec_from_row(winner_row)
        if not _payload_matches(spec, req):
            raise HTTPException(
                409, "idempotency_key already used with a different payload")
        if winner_row["status"] in _TERMINAL_OR_REJECTED:
            return JSONResponse(status_code=200, content={
                "job_id": winner_row["job_id"], "state": winner_row["status"],
                "idempotent_replay": True, "terminal": True,
            })
    try:
        await _tc.submit_job(spec)
    except Exception as e:
        # Job persisted but not submitted. Return 503 so the caller retries the
        # idempotent POST; the replay path re-submits and recovers.
        raise HTTPException(503, f"scheduler unavailable: {e}")
    admission = await _await_admission(job_id)
    if admission == "rejected":
        _registry.update_status(
            job_id, models.REJECTED_STATE, "queue limit exceeded")
        return JSONResponse(status_code=429, content={
            "error": "queue_limit_exceeded", "job_id": job_id, "admitted": False,
        })
    if admission == "pending":
        # No durable admission decision within the timeout: the scheduler is
        # overloaded. This is NOT acceptance (and not rejection), so return 503 and
        # let the caller retry the idempotent POST, which re-submits and recovers.
        raise HTTPException(
            503, "scheduler admission decision timed out; retry idempotently")
    return JSONResponse(status_code=202, content={"job_id": job_id, "state": "QUEUED", "idempotency_key": key})


async def _await_admission(job_id: str, timeout_s: float = 4.0) -> str:
    loop = asyncio.get_event_loop()
    dl = loop.time() + timeout_s
    while loop.time() < dl:
        adm = await _tc.get_admission(job_id)
        if adm in ("admitted", "rejected"):
            return adm
        await asyncio.sleep(0.05)
    return "pending"  # scheduler overloaded: neither accepted nor rejected


def _merge_status(status: dict, row: dict) -> dict:
    """Overlay the registry's observed timestamps and identity on the workflow's
    authoritative status. The workflow owns state; the registry owns when each
    transition was observed (created/started/completed)."""
    merged = dict(status)
    for key in ("created_iso", "started_iso", "completed_iso", "deadline_iso"):
        merged[key] = row.get(key) or status.get(key) or ""
    merged["job_class"] = row.get("job_class") or status.get("job_class")
    merged["priority"] = row.get("priority", status.get("priority", 0))
    return merged


@app.get("/jobs/{job_id}")
async def get_job(job_id: str):
    _require_app()
    row = _registry.get(job_id)
    status = await _tc.get_job_status(job_id)
    if status:
        return _merge_status(status, row) if row else status
    if not row:
        raise HTTPException(404, "job not found")
    return _row_to_status(row)


@app.get("/jobs")
async def list_jobs():
    _require_app()
    return _registry.list_all()


async def _awaiting_approval(job_id: str) -> bool:
    """Authoritative workflow check: is the job currently awaiting an approval?
    Used to stamp an approval with its submission-time eligibility so a premature
    approval (submitted before WAITING_EVENT) is never accepted later, even if an
    outbox relay delivers it after the job reached WAITING_EVENT. Queries the
    workflow (not the lagging registry projection) to avoid rejecting a valid
    on-time approval during the RUNNING->WAITING_EVENT projection window."""
    try:
        st = await _tc.get_job_status(job_id)
        return bool(st and st.get("pending_approval_id"))
    except Exception:
        # Workflow not running yet -> it cannot be awaiting an approval.
        return False


@app.post("/jobs/{job_id}/events")
async def submit_event(job_id: str, req: EventRequest):
    _require_app()
    event = models.ExternalEvent(
        event_id=req.event_id or str(uuid.uuid4()),
        job_id=job_id,
        event_type=req.event_type,
        payload=req.payload,
        received_iso=_now_iso(),
    )
    if event.event_type == models.EventType.APPROVAL.value:
        # Stamp submission-time eligibility so a premature approval stays inert even
        # if its delivery is deferred via the outbox (crash / Temporal unavailability).
        event.awaiting_approval = await _awaiting_approval(job_id)
    row = _registry.get(job_id)
    if row is None:
        raise HTTPException(404, "job not found")
    state = row["status"]
    tenant = row["tenant_id"]

    # Registration serializes conflicts before signaling the workflow.
    status, delivery_id, prev_outcome, eff_awaiting = _registry.register_event(
        event.event_id, job_id, event.event_type, req.payload, event.received_iso,
        event.awaiting_approval,
    )
    # Reuse submission-time approval eligibility on every redelivery.
    event.awaiting_approval = eff_awaiting
    if status in ("conflict_cross_job", "conflict_envelope_mismatch"):
        _structured_event(status, event, tenant, state)
        return JSONResponse(status_code=409, content={
            "job_id": job_id, "event_id": event.event_id, "outcome": status, "state": state,
        })
    if status == "redelivery" and prev_outcome != "delivering":
        # Confirmed event IDs are deduplicated without signaling again.
        _registry.update_delivery_outcome(delivery_id, "deduplicated")
        _structured_event("deduplicated", event, tenant, state)
        return {"job_id": job_id, "event_id": event.event_id, "outcome": "deduplicated", "state": state}
    # Complete a new or previously unconfirmed delivery.

    if state in models.TERMINAL_STATES:
        _registry.update_delivery_outcome(delivery_id, "ignored_terminal")
        _structured_event("ignored_terminal", event, tenant, state)
        return {"job_id": job_id, "event_id": event.event_id, "outcome": "ignored_terminal", "state": state}

    # The outbox row exists before the Temporal signal and is refined afterward.

    if req.event_type == models.EventType.CANCEL.value:
        # Notify both scheduler and child to cover queued and running states.
        try:
            await _tc.cancel_queued(job_id)
        except Exception as e:
            raise HTTPException(503, f"scheduler unavailable: {e}")
        try:
            delivered = await _tc.try_signal(job_id, event)
        except Exception as e:
            raise HTTPException(503, f"temporal unavailable: {e}")
        if delivered:
            # Prefer the workflow's confirmed classification.
            outcome = await _confirm_event(job_id, event.event_id) or "cancel_requested"
        else:
            outcome = "cancelled_while_queued"
        _registry.update_delivery_outcome(delivery_id, outcome)
        _structured_event(outcome, event, tenant, state)
        return {"job_id": job_id, "event_id": event.event_id, "outcome": outcome, "state": state}

    # approval / test event
    if state == models.JobState.QUEUED.value:
        _registry.update_delivery_outcome(delivery_id, "invalid_state_queued")
        _structured_event("invalid_state", event, tenant, state)
        return JSONResponse(status_code=409, content={
            "job_id": job_id, "event_id": event.event_id, "outcome": "invalid_state",
            "reason": "job_queued", "state": state,
        })
    try:
        delivered = await _tc.try_signal(job_id, event)
    except Exception as e:
        raise HTTPException(503, f"temporal unavailable: {e}")
    if not delivered:
        # registry said RUNNING/WAITING but the workflow is not started yet (race);
        # the job is effectively still queued.
        _registry.update_delivery_outcome(delivery_id, "not_delivered")
        _structured_event("not_delivered", event, tenant, state)
        return JSONResponse(status_code=409, content={
            "job_id": job_id, "event_id": event.event_id, "outcome": "not_delivered", "state": state,
        })
    # Record what the workflow did, not merely that the signal was sent.
    outcome = await _confirm_event(job_id, event.event_id) or "delivered"
    _registry.update_delivery_outcome(delivery_id, outcome)
    _structured_event(outcome, event, tenant, state)
    return {"job_id": job_id, "event_id": event.event_id, "outcome": outcome, "state": state}


async def _confirm_event(job_id: str, event_id: str, tc: TemporalClient | None = None,
                         timeout_s: float = 1.5):
    """Poll the workflow's recorded processing result for an event. Returns the
    confirmed outcome string, or None if the workflow has not reported it yet."""
    tc = tc or _tc
    loop = asyncio.get_event_loop()
    dl = loop.time() + timeout_s
    while loop.time() < dl:
        res = await tc.get_event_result(job_id, event_id)
        if res and res.get("outcome"):
            return res["outcome"]
        await asyncio.sleep(0.05)
    return None


def _structured_event(outcome: str, event: models.ExternalEvent, tenant: str, state_before: str) -> None:
    metrics.structured_log(
        kind="event", event_id=event.event_id, job_id=event.job_id, tenant_id=tenant,
        event_type=event.event_type, approval_id=(
            event.payload or {}).get("approval_id"),
        outcome=outcome, state_before=state_before,
    )


@app.post("/jobs/{job_id}/cancel")
async def cancel_job(job_id: str):
    return await submit_event(
        job_id,
        EventRequest(event_id="cancel-" + uuid.uuid4().hex,
                     event_type=models.EventType.CANCEL.value, payload={}),
    )


@app.get("/load")
async def load():
    _require_app()
    snap = await _tc.scheduler_load()
    if snap is None:
        raise HTTPException(404, "scheduler not running")
    return snap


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


async def _relay_once(tc: TemporalClient, registry: JobRegistry) -> bool:
    """Attempt each pending outbox delivery once; report whether any progressed."""
    progressed = False
    for d in registry.pending_deliveries():
        ev = models.ExternalEvent(
            event_id=d["event_id"], job_id=d["job_id"], event_type=d["event_type"],
            payload=json.loads(d["payload"]) if d.get("payload") else {},
            received_iso=d["received_iso"],
            awaiting_approval=None if d.get("awaiting_approval") is None
            else bool(d["awaiting_approval"]),
        )
        row = registry.get(d["job_id"])
        if row is None or row["status"] in {s.value for s in models.TERMINAL_STATES}:
            registry.update_delivery_outcome(d["id"], "ignored_terminal")
            progressed = True
            continue
        if ev.event_type == models.EventType.CANCEL.value:
            try:
                await tc.cancel_queued(d["job_id"])
            except Exception:
                continue  # scheduler/temporal down -> keep delivering, retry later
        try:
            delivered = await tc.try_signal(d["job_id"], ev)
        except Exception:
            continue  # Temporal down -> keep delivering, retry later
        if not delivered:
            # Leave it pending until the workflow is running.
            continue
        outcome = await _confirm_event(
            d["job_id"], d["event_id"], tc=tc) or "delivered"
        registry.update_delivery_outcome(d["id"], outcome)
        progressed = True
    return progressed


def _replay_outbox() -> None:
    """Startup outbox drain: deliver any event left in the outbox by a crash (before
    the signal, or after the signal but before the result was saved). A startup
    failure is non-fatal — the background relay keeps retrying with backoff."""
    try:
        asyncio.run(_relay_once(_tc, _registry))
    except Exception:
        pass


def _scheduler_config() -> tuple[str, int, int, int]:
    """Scheduling policy and limits are read once by the API process and captured as
    durable scheduler input (the scheduler never reads mutable environment)."""
    limits = config.SETTINGS.limits
    return (
        os.environ.get("POLICY", "fifo"),
        int(os.environ.get("MAX_CONCURRENCY", str(limits.max_concurrency))),
        int(os.environ.get("MAX_PER_USER", str(limits.max_per_user))),
        int(os.environ.get("QUEUE_LIMIT", str(limits.queue_limit))),
    )


def _start_outbox_relay() -> None:
    """Retry pending outbox deliveries with bounded backoff."""
    policy, mc, mpu, ql = _scheduler_config()
    cfg = config.SETTINGS

    def _run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        tc = None
        backoff = 1.0
        while True:
            progressed = False
            if tc is None:
                try:
                    tc = loop.run_until_complete(TemporalClient(
                        cfg.temporal.host, cfg.temporal.namespace,
                        cfg.temporal.task_queue, cfg.temporal.scheduler_workflow_id,
                        policy, mc, mpu, ql,
                    ).connect())
                except Exception:
                    tc = None  # Temporal down -> reconnect on the next iteration
            if tc is not None:
                try:
                    progressed = loop.run_until_complete(
                        _relay_once(tc, _registry))
                except Exception:
                    progressed = False
                    tc = None  # stale connection -> reconnect on the next iteration
            backoff = 1.0 if progressed else min(backoff * 2, 10.0)  # bounded backoff
            time.sleep(backoff)

    threading.Thread(target=_run, daemon=True, name="outbox-relay").start()


def run_api(port: int = 8000) -> None:
    import uvicorn

    cfg = config.SETTINGS
    registry = JobRegistry()
    policy, mc, mpu, ql = _scheduler_config()
    tc = TemporalClient(
        cfg.temporal.host, cfg.temporal.namespace, cfg.temporal.task_queue,
        cfg.temporal.scheduler_workflow_id, policy, mc, mpu, ql,
    )

    async def _bootstrap():
        await tc.connect()
        await tc.ensure_scheduler()

    asyncio.run(_bootstrap())
    create_app(registry, tc, cfg.limits.default_deadline_seconds)
    _replay_outbox()  # deliver any event left in the outbox by a crash
    _start_outbox_relay()  # background relay: auto-deliver pending events (bounded backoff)
    # Loopback by default; containers bind 0.0.0.0 so the published port works.
    host = os.environ.get("HARNESS_API_HOST", "127.0.0.1")
    uvicorn.run(app, host=host, port=port)


if __name__ == "__main__":
    run_api(port=int(os.environ.get("HARNESS_API_PORT", config.SETTINGS.api_port)))
