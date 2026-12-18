import time
import uuid
from datetime import datetime, timedelta, timezone

from .helpers import open_registry, wait_for_state


def test_crash_before_signal_redelivery_delivers(client):
    """A delivery left unconfirmed by an API crash completes on client retry."""
    j = client.create_job(
        "u-ob", idempotency_key="itest-ob-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    reg = open_registry()
    eid = "ob-" + uuid.uuid4().hex[:6]
    # Simulate the crash: delivery is durable in SQLite as 'delivering' but never sent.
    reg.register_event(
        eid,
        j,
        "approval",
        {"decision": "approve", "approval_id": aid},
        "",
        awaiting_approval=True,
    )
    # A client retry with the SAME event_id completes the pending delivery (delivers).
    r = client.approve(j, aid, event_id=eid)
    assert r["body"]["outcome"] in ("approved", "deduplicated"), r
    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"


def wait_for_outbox(reg, timeout=30):
    """Wait for the background outbox relay to deliver every pending event."""
    dl = time.time() + timeout
    while time.time() < dl:
        if not reg.pending_deliveries():
            return True
        time.sleep(0.5)
    return False


def test_outbox_auto_delivery_before_signal(client):
    """A delivery written before signaling is delivered by the background relay
    after recovery — no API restart,
    no client re-request — and the outbox drains empty with no duplicate transition."""
    j = client.create_job(
        "u-ob1",
        idempotency_key="itest-ob1-" + uuid.uuid4().hex[:6],
        deadline_seconds=120,
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    reg = open_registry()
    eid = "ob1-" + uuid.uuid4().hex[:8]
    # Simulate a crash after registration but before signaling.
    reg.register_event(
        eid,
        j,
        "approval",
        {"decision": "approve", "approval_id": aid},
        "",
        awaiting_approval=True,
    )
    # NO client call — the background relay must deliver it automatically
    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"
    assert wait_for_outbox(reg), "outbox must be empty after the relay delivers"
    assert len([e for e in reg.get_events(j) if e["event_id"] == eid]) == 1


def test_outbox_auto_delivery_after_signal_before_save(client):
    """Leave a real pending row after the worker acknowledged a direct Signal."""
    import asyncio

    from src.config import SETTINGS
    from src.models import ExternalEvent
    from src.orchestration.client import TemporalClient

    jid = client.create_job("outbox", idempotency_key=uuid.uuid4().hex)["body"][
        "job_id"
    ]
    approval = wait_for_state(client, jid, {"WAITING_EVENT"})["pending_approval_id"]
    event = ExternalEvent(uuid.uuid4().hex, jid, "test_event", {"kind": "probe"})
    reg = open_registry()

    async def lose_ack():
        cfg = SETTINGS.temporal
        tc = await TemporalClient(
            cfg.host, cfg.namespace, cfg.task_queue, cfg.scheduler_workflow_id
        ).connect()
        reg.register_event(event.event_id, jid, event.event_type, event.payload, "")
        assert any(d["event_id"] == event.event_id for d in reg.pending_deliveries())
        assert await tc.try_signal(jid, event)
        # Simulate API death by omitting the acknowledgment write.

    try:
        asyncio.run(lose_ack())
        assert wait_for_outbox(reg)
        assert reg.get_events(jid)[0]["outcome"] == "logged"
        waiting = wait_for_state(client, jid, {"WAITING_EVENT"})
        assert waiting["dup_events"] >= 1
        assert waiting["pending_approval_id"] == approval
        client.approve(jid, approval)
        final = wait_for_state(client, jid, {"SUCCEEDED"})
        assert final["terminal_transitions"] == 1
        assert len(final["approvals"]) == 1
    finally:
        reg.close()


def test_premature_approval_outbox_relay_rejected(client):
    """An ineligible approval left in the outbox by a crash is classified as
    late_approval when the relay delivers it after the job reached
    WAITING_EVENT — it must never become a valid approval. The job stays waiting; the
    delivery is confirmed late_approval and the outbox drains."""
    j = client.create_job(
        "u-pa", idempotency_key="itest-pa-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    reg = open_registry()
    eid = "pa-" + uuid.uuid4().hex[:8]
    # Simulate a PREMATURE approval (registered while the job was not awaiting) that
    # an API crash left in the outbox as 'delivering' with awaiting_approval=0.
    status, did, _, _ = reg.register_event(
        eid,
        j,
        "approval",
        {"decision": "approve", "approval_id": aid},
        "",
        awaiting_approval=False,
    )
    assert status == "new"
    # The relay auto-delivers it to the now-WAITING_EVENT job; the workflow MUST
    # reject it as late_approval (premature), never approve it.
    assert wait_for_outbox(reg), "outbox must drain (delivery confirmed)"
    s = client.get_job(j)["body"]
    assert s["state"] == "WAITING_EVENT", "premature approval must not approve the job"
    assert s["pending_approval_id"] == aid, "job must still be awaiting its approval"
    rows = [x for x in reg.get_event_deliveries(j) if x["event_id"] == eid]
    assert rows and rows[-1]["outcome"] == "late_approval", (
        f"Expected late_approval, got {rows[-1]['outcome'] if rows else 'none'}"
    )


def test_premature_approval_client_retry_rejected(client):
    """A client retry cannot make a premature approval valid: an approval first
    registered while the job was NOT awaiting approval (awaiting_approval=False, left
    pending in the outbox) is re-delivered on a client HTTP retry of the SAME event_id
    with the CANONICAL awaiting_approval=False — not recomputed as True — so the
    workflow rejects it as late_approval even though the job is now in WAITING_EVENT.
    Whichever of the relay or the client retry delivers first, the premature approval
    must never approve the job."""
    j = client.create_job(
        "u-pc", idempotency_key="itest-pc-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    reg = open_registry()
    eid = "pc-" + uuid.uuid4().hex[:8]
    # First (premature) submission, left pending in the outbox with awaiting_approval=0.
    reg.register_event(
        eid,
        j,
        "approval",
        {"decision": "approve", "approval_id": aid},
        "",
        awaiting_approval=False,
    )
    # Client HTTP retry of the SAME event_id, issued now that the job is awaiting.
    # register_event must return the CANONICAL awaiting_approval=False, which the API
    # uses for the signal, so the workflow rejects it.
    client.approve(j, aid, event_id=eid)
    assert wait_for_outbox(reg), "outbox must drain"
    s = client.get_job(j)["body"]
    assert s["state"] == "WAITING_EVENT", "premature approval must not approve the job"
    assert s["pending_approval_id"] == aid, "job must still be awaiting its approval"
    rows = [x for x in reg.get_event_deliveries(j) if x["event_id"] == eid]
    assert rows and rows[-1]["outcome"] == "late_approval", (
        f"Expected late_approval, got {rows[-1]['outcome'] if rows else 'none'}"
    )


def test_relay_submits_committed_job_without_http_retry(client):
    """Simulate API death immediately after commit, before the first signal."""
    from dataclasses import asdict

    from src.models import JobSpec

    now = datetime.now(timezone.utc)
    jid = f"job-{uuid.uuid4().hex}"
    spec = JobSpec(
        job_id=jid,
        tenant_id="interrupted",
        request="Which retrieval metrics are useful?",
        created_iso=now.isoformat(),
        deadline_iso=(now + timedelta(minutes=2)).isoformat(),
    )
    registry = open_registry()
    try:
        registry.create_or_get("interrupted-" + jid, asdict(spec))
        wait_for_state(client, jid, {"WAITING_EVENT"})
        assert not any(row["job_id"] == jid for row in registry.pending_submissions())
        client.cancel(jid)
        result = wait_for_state(client, jid, {"CANCELLED"})
        assert result["terminal_transitions"] == 1
    finally:
        registry.close()
