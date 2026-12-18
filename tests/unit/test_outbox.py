import asyncio
from dataclasses import asdict

import pytest

from src import models
from src.api.schemas import EventRequest
from src.api.server import (
    _recover_submissions,
    _register_and_deliver,
    _relay_once,
    app,
)
from src.models import JobSpec
from src.storage.registry import JobRegistry


class _FakeTemporalClient:
    """A controllable outbox relay for testing confirmation and retry."""

    def __init__(self, delivered=True, raises=False, outcome=None):
        self._delivered = delivered
        self._raises = raises
        self._outcome = outcome
        self.signal_count = 0

    async def try_signal(self, job_id, event):
        self.signal_count += 1
        if self._raises:
            raise RuntimeError("temporal down")
        return self._delivered

    async def cancel_queued(self, job_id):
        return None

    async def get_event_result(self, job_id, event_id):
        return {"outcome": self._outcome} if self._outcome else None


def test_outbox_relay_leaves_delivery_pending_on_failed_signal(tmp_path):
    """A failed signal leaves the delivery pending for a later relay attempt."""

    reg = JobRegistry(tmp_path / "r.db")
    reg.create_or_get(
        "k1",
        {
            "job_id": "job1",
            "tenant_id": "u1",
            "job_class": "short",
            "priority": 0,
            "created_iso": "2026-01-01T00:00:00+00:00",
            "deadline_iso": "",
        },
    )
    # job1 is not terminal
    reg.update_status("job1", models.JobState.RUNNING.value)
    reg.register_event("E1", "job1", "approval", {"a": 1}, "")

    # try_signal returns False -> not delivered, delivery stays 'delivering'
    fake = _FakeTemporalClient(delivered=False)
    progressed = asyncio.run(_relay_once(fake, reg))
    assert not progressed
    assert reg.pending_deliveries(), "delivery must remain in the outbox"

    # Temporal down (try_signal raises) -> delivery stays 'delivering', no crash
    reg.update_delivery_outcome(reg.pending_deliveries()[0]["id"], "delivering")
    fake2 = _FakeTemporalClient(raises=True)
    progressed = asyncio.run(_relay_once(fake2, reg))
    assert not progressed
    assert reg.pending_deliveries(), (
        "delivery must remain in the outbox while Temporal is down"
    )


def test_outbox_relay_delivers_and_confirms(tmp_path):
    """A confirmed delivery drains the outbox."""

    reg = JobRegistry(tmp_path / "r.db")
    reg.create_or_get(
        "k1",
        {
            "job_id": "job1",
            "tenant_id": "u1",
            "job_class": "short",
            "priority": 0,
            "created_iso": "2026-01-01T00:00:00+00:00",
            "deadline_iso": "",
        },
    )
    reg.update_status("job1", models.JobState.WAITING_EVENT.value)
    _, did, _, _ = reg.register_event("E1", "job1", "approval", {"a": 1}, "")

    fake = _FakeTemporalClient(delivered=True, outcome="approved")
    progressed = asyncio.run(_relay_once(fake, reg))
    assert progressed
    assert not reg.pending_deliveries(), (
        "outbox must be empty after a confirmed delivery"
    )
    outs = [r["outcome"] for r in reg.get_event_deliveries() if r["id"] == did]
    assert outs == ["approved"]


@pytest.mark.parametrize("admission", ["pending", "admitted", "rejected"])
def test_submission_recovery_resolves_crash_window(tmp_path, admission):
    class Temporal:
        sent = []

        async def get_admission(self, job):
            return admission

        async def submit_job(self, spec):
            self.sent.append(spec)

    path = tmp_path / "jobs.db"
    db = JobRegistry(path)
    spec = JobSpec("id", "alice", request="preserve the original question")
    db.create_or_get("key", asdict(spec))
    db.close()
    db = JobRegistry(path)
    client = Temporal()
    for _ in range(2):
        asyncio.run(_recover_submissions(client, db, {}))
    assert client.sent == ([spec] if admission == "pending" else [])
    assert db.pending_submissions() == []
    db.close()


def test_unavailable_admission_does_not_block_other_submissions(tmp_path):
    class Temporal:
        async def get_admission(self, job):
            if job == "first":
                raise TimeoutError
            return "admitted"

    db = JobRegistry(tmp_path / "jobs.db")
    for jid in ["first", "second"]:
        db.create_or_get(jid, asdict(JobSpec(jid, "alice")))
    asyncio.run(_recover_submissions(Temporal(), db, {}))
    assert [row["job_id"] for row in db.pending_submissions()] == ["first"]
    db.close()


@pytest.mark.parametrize(
    ("state", "outcome"),
    [("QUEUED", "invalid_state_queued"), ("SUCCEEDED", "ignored_terminal")],
)
def test_api_crash_before_ack_does_not_enqueue_local_rejection(
    tmp_path, monkeypatch, state, outcome
):
    registry = JobRegistry(tmp_path / "jobs.db")
    registry.create_or_get("key", asdict(JobSpec("id", "alice")))
    registry.update_status("id", state)
    monkeypatch.setattr(app.state, "registry", registry, raising=False)
    monkeypatch.setattr(app.state, "temporal", object(), raising=False)

    def simulate_crash(*args):
        raise RuntimeError("API stopped")

    monkeypatch.setattr(registry, "update_delivery_outcome", simulate_crash)
    request = EventRequest(event_id="event", event_type="test_event")
    with pytest.raises(RuntimeError, match="API stopped"):
        asyncio.run(_register_and_deliver("id", request))
    registry.close()
    reopened = JobRegistry(tmp_path / "jobs.db")
    assert reopened.pending_deliveries() == []
    assert reopened.get_event_deliveries("id")[0]["outcome"] == outcome
    assert reopened.register_event("event", "id", "test_event", {}, "")[2] == outcome
    reopened.close()
