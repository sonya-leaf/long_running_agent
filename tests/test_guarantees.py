"""Small regressions that need no server or API credentials."""

import asyncio
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from pydantic import ValidationError

from src import agent, workflows
from src.config import SETTINGS
from src.models import REJECTED_STATE, TERMINAL_STATES, ExternalEvent, JobSpec, JobState
from src.registry import JobRegistry
from src.schemas import CreateJobRequest, EventRequest


@pytest.mark.parametrize("final", [*sorted(TERMINAL_STATES), REJECTED_STATE])
def test_projection_cannot_reopen(tmp_path, final):
    registry = JobRegistry(tmp_path / "jobs.db")
    registry.create_or_get("key", asdict(JobSpec("id", "alice")))
    assert registry.update_status("id", final, completed_iso="done")
    assert not registry.update_status("id", JobState.RUNNING, started_iso="late")
    assert not registry.update_status("id", JobState.FAILED, error="late")
    row = registry.get("id")
    assert (row["status"], row["started_iso"], row["completed_iso"]) == (
        final,
        None,
        "done",
    )
    registry.close()


def test_first_start_survives_retry_and_resume(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")
    registry.create_or_get("key", asdict(JobSpec("id", "alice")))
    registry.update_status("id", JobState.RUNNING, started_iso="first")
    registry.update_status("id", JobState.WAITING_EVENT)
    registry.update_status("id", JobState.RUNNING, started_iso="later")
    assert registry.get("id")["started_iso"] == "first"
    registry.close()


def test_confirmed_duplicate_never_reenters_outbox(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")
    args = ("e", "job", "test_event", {}, "")
    _, delivery, _, _ = registry.register_event(*args)
    registry.update_delivery_outcome(delivery, "logged")
    registry.register_event(*args)
    assert not registry.pending_deliveries()
    assert registry.get_events("job")[0]["outcome"] == "logged"
    registry.close()


def test_duplicate_signal_keeps_original_confirmation():
    job = workflows.ResearchJobWorkflow()
    event = ExternalEvent("id", "job")
    asyncio.run(job.submit_event(event))
    job.state = JobState.CANCELLED
    asyncio.run(job.submit_event(event))
    assert job.dup_events == 1
    assert job.get_event_result("id")["outcome"] == "logged"


def test_round_robin_cursor_survives_drained_tenant(monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: now)
    scheduler = workflows.SchedulerWorkflow()
    scheduler.max_concurrency = scheduler.max_per_user = 1
    scheduler.policy_name = "fair"
    scheduler.pending = {"alice": ["a"], "carol": ["c"]}
    scheduler.last_user = "bob"
    assert scheduler._pick_next() == ("new", "carol", "c")


def test_approved_job_waiting_for_a_slot_counts_as_queued(monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: now)
    scheduler = workflows.SchedulerWorkflow()
    scheduler.job_user["j"] = "alice"
    scheduler.job_mode["j"] = "waiting"
    scheduler.resume_pending["j"] = now - timedelta(seconds=3)
    snapshot = scheduler.get_load()
    assert snapshot.queued_total == 1
    assert snapshot.queue_per_user == {"alice": 1}
    assert snapshot.waiting_total == snapshot.running_total == 0
    assert snapshot.oldest_queued_age_seconds == 3


@pytest.mark.parametrize("event_id", ["", " ", "x" * 201])
def test_event_requires_a_bounded_identity(event_id):
    with pytest.raises(ValidationError):
        EventRequest(event_id=event_id, event_type="cancel")


def test_conflicting_deadlines_rejected():
    with pytest.raises(ValidationError):
        CreateJobRequest(
            tenant_id="x", deadline_iso="2035-01-01T00:00:00Z", deadline_seconds=10
        )


def test_zero_does_not_disable_retry_cap():
    with pytest.raises(ValueError, match="max_attempts"):
        replace(SETTINGS, retry=replace(SETTINGS.retry, max_attempts=0))


def test_no_implicit_insecure_tls_retry(monkeypatch):
    calls = []

    async def fail(self, url, **kwargs):
        calls.append(url)
        raise httpx.ConnectError("untrusted certificate")

    monkeypatch.setattr(httpx.AsyncClient, "post", fail)
    monkeypatch.setattr(agent, "SETTINGS", replace(SETTINGS, llm_api_key="test-key"))
    with pytest.raises(agent.TransientError):
        asyncio.run(agent.OpenAILLM()._chat("system", "question"))
    assert len(calls) == 1


def test_report_replacement_is_idempotent(tmp_path):
    store = agent.ReportStore(tmp_path)
    for _ in range(2):
        store.save("job", "Résumé")
    assert list(tmp_path.iterdir()) == [tmp_path / "job.md"]
    assert (tmp_path / "job.md").read_text() == "Résumé"


@pytest.mark.parametrize(
    "payload",
    [
        {"approval_id": "", "decision": "approve"},
        {"approval_id": 1, "decision": "reject"},
        {"approval_id": "id", "decision": "yes"},
        {"approval_id": "id", "decision": "approve", "notes": "x" * 8192},
    ],
)
def test_bad_approvals_fail_before_registration(payload):
    with pytest.raises(ValidationError):
        EventRequest(event_id="test", event_type="approval", payload=payload)


def test_legacy_ca_support_keeps_host_and_chain_checks(monkeypatch):
    import ssl

    monkeypatch.setattr(
        agent, "SETTINGS", replace(SETTINGS, legacy_ca_compatibility=True)
    )
    context = agent._tls_verification()
    assert context.check_hostname
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert not context.verify_flags & ssl.VERIFY_X509_STRICT


@pytest.mark.parametrize("policy", ["fifo", "fair"])
def test_simultaneous_arrivals_follow_signal_order_through_rollover(
    monkeypatch, policy
):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: now)
    scheduler = workflows.SchedulerWorkflow()
    scheduler.policy_name = policy
    scheduler.max_concurrency = scheduler.max_per_user = 1
    scheduler._ready = True
    for jid in ("z", "b", "a"):
        asyncio.run(scheduler.submit(JobSpec(jid, "alice")))
    restored = workflows.SchedulerWorkflow()
    restored._restore(scheduler._snapshot())
    assert restored._pick_next() == ("new", "alice", "z")
    restored._forget("z")
    assert restored._pick_next() == ("new", "alice", "b")
    assert "z" not in restored.arrival_order


def test_new_deadline_expires_while_dispatch_is_suspended(monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: now)
    scheduler = workflows.SchedulerWorkflow()
    scheduler._ready = True
    scheduler.max_concurrency = scheduler.max_per_user = 2
    scheduled, recorded = [], []

    async def start(jid):
        nonlocal now
        scheduled.append(jid)
        now += timedelta(seconds=2)

    async def record(_, jid, state, *args):
        recorded.append((jid, state))

    monkeypatch.setattr(scheduler, "_start_child", start)
    monkeypatch.setattr(scheduler, "_run_scheduler_activity", record)
    asyncio.run(scheduler.submit(JobSpec("a", "alice")))
    deadline = (now + timedelta(seconds=1)).isoformat()
    asyncio.run(scheduler.submit(JobSpec("b", "alice", deadline_iso=deadline)))
    asyncio.run(scheduler._dispatch())
    assert scheduled == ["a"]
    assert recorded == [("b", "TIMED_OUT")]


@pytest.mark.parametrize("admission", ["pending", "admitted", "rejected"])
def test_submission_recovery_resolves_crash_window(tmp_path, admission):
    from src.api_server import _recover_submissions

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
    from src.api_server import _recover_submissions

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


def test_recent_activity_is_scoped_to_one_job_and_omits_payloads(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")
    for number in range(25):
        for job in ("a", "b"):
            registry.register_event(
                f"{job}-{number}", job, "test_event", {"text": "private"}, ""
            )
    summary = registry.activity_summary("a", limit=20)
    assert summary["has_earlier"]
    rows = summary["deliveries"]
    assert [row["event_id"] for row in rows] == [f"a-{n}" for n in range(24, 4, -1)]
    assert all("payload" not in row for row in rows)
    assert not registry.activity_summary("b", limit=25)["has_earlier"]
    registry.close()


def test_waiting_snapshot_is_atomic_and_immutable_after_completion(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")
    registry.create_or_get("key", asdict(JobSpec("id", "alice")))
    details = {"job_id": "id", "state": "WAITING_EVENT", "pending_approval_id": "a1"}
    with pytest.raises(ValueError, match="identity"):
        registry.update_status("id", "RUNNING", details=details)
    assert registry.get("id")["status"] == "QUEUED"
    registry.update_status("id", "WAITING_EVENT", details=details, draft="draft")
    registry.close()
    registry = JobRegistry(tmp_path / "jobs.db")
    assert registry.job_view("id") == {"details": details, "draft": "draft"}
    registry.update_status("id", "RUNNING")
    assert registry.job_view("id") is None
    final = {"job_id": "id", "state": "SUCCEEDED"}
    registry.update_status("id", "SUCCEEDED", details=final)
    assert not registry.update_status(
        "id", "WAITING_EVENT", details=details, draft="stale"
    )
    assert registry.job_view("id") == {"details": final, "draft": None}
    registry.close()


@pytest.mark.parametrize(
    ("state", "outcome"),
    [("QUEUED", "invalid_state_queued"), ("SUCCEEDED", "ignored_terminal")],
)
def test_api_crash_before_ack_does_not_enqueue_local_rejection(
    tmp_path, monkeypatch, state, outcome
):
    from src.api_server import _register_and_deliver, app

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


def test_job_history_records_failed_and_successful_retries(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")
    registry.create_or_get("key", asdict(JobSpec("id", "alice")))
    registry.record_work("id", 1.25, step="publish", attempt=1, outcome="failed")
    registry.record_work("id", 0.75, step="publish", attempt=2)
    summary = registry.activity_summary("id", limit=1)
    assert summary["has_earlier_steps"]
    assert summary["work_seconds"] == 2
    assert summary["finished_attempts"] == 2
    assert summary["steps"][0]["attempt"] == 2
    assert registry.activity_summary("id", 2)["steps"][1]["outcome"] == "failed"
    registry.close()
