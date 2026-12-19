import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

from temporalio import workflow

from src import models
from src.orchestration.scheduler import SchedulerWorkflow


def test_scheduler_bound_admission_evicts_rejected():
    wf = SchedulerWorkflow({"arrival_order": {}})

    wf.queue_limit = 0
    wf.max_concurrency = 0
    cap = 1000

    for i in range(cap + 50):
        jid = f"rej-{i}"

        wf.admission[jid] = "rejected"

    wf._bound_admission()

    assert len(wf.admission) <= cap
    assert "rej-0" not in wf.admission
    assert f"rej-{cap + 49}" in wf.admission

    wf.admission["active-1"] = "admitted"
    wf.admission["active-2"] = "admitted"
    wf._bound_admission()

    assert wf.admission.get("active-1") == "admitted"
    assert wf.admission.get("active-2") == "admitted"


def test_pick_next_unified_fair_no_resume_starvation(monkeypatch):
    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)

    monkeypatch.setattr(workflow, "now", lambda: fixed)

    wf = SchedulerWorkflow({"arrival_order": {}})

    wf.max_concurrency = 4
    wf.max_per_user = 2
    wf.policy_name = "fair"
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

    wf.resume_pending = {"a1": t0, "a2": t0 + timedelta(seconds=1)}
    wf.pending = {"bob": ["b1"]}
    wf.job_user = {"a1": "alice", "a2": "alice", "b1": "bob"}
    wf.running_per_user = {}
    wf.enqueued_at = {"b1": t0}
    wf.last_user = None

    def _pick():
        c = wf._pick_next()

        assert c is not None

        kind, u, jid = c

        wf.last_user = u

        if kind == "resume":
            wf.resume_pending.pop(jid, None)
        else:
            wf.pending[u].remove(jid)

            if not wf.pending[u]:
                wf.pending.pop(u, None)

        return c

    p1, p2, p3 = _pick(), _pick(), _pick()

    assert p1 == ("resume", "alice", "a1")
    assert p2 == ("new", "bob", "b1")
    assert p3 == ("resume", "alice", "a2")

    wf.pending = {"bob": ["b1"]}
    wf.resume_pending = {}
    wf.job_user = {"b1": "bob"}
    wf.enqueued_at = {"b1": t0}
    wf.running_per_user = {"alice": 2}
    wf.last_user = None

    assert wf._pick_next() == ("new", "bob", "b1")


def test_dispatch_dequeues_new_job_exactly_once(monkeypatch):
    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)

    monkeypatch.setattr(workflow, "now", lambda: fixed)

    wf = SchedulerWorkflow({"arrival_order": {}})

    wf.max_concurrency = 4
    wf.max_per_user = 2
    wf.policy_name = "fair"
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    wf.pending = {"alice": ["a1", "a2"], "bob": ["b1"]}
    wf.pending_ids = {"a1", "a2", "b1"}
    wf.job_user = {"a1": "alice", "a2": "alice", "b1": "bob"}

    wf.enqueued_at = {"a1": t0, "a2": t0 + timedelta(seconds=1), "b1": t0}
    wf.running_per_user = {}
    wf.resume_pending = {}
    wf.last_user = None

    dispatched = []

    while True:
        c = wf._pick_next()

        if c is None:
            break

        kind, u, jid = c

        wf.last_user = u

        if kind == "resume":
            wf.resume_pending.pop(jid, None)
        else:
            wf._dequeue_new(jid, u)
            wf.running.add(jid)
            wf.running_per_user[u] = wf.running_per_user.get(u, 0) + 1
            dispatched.append(jid)

    assert sorted(dispatched) == ["a1", "a2", "b1"]
    assert len(dispatched) == len(set(dispatched))
    assert wf.pending == {} and wf.pending_ids == set()
    assert wf._pick_next() is None


def test_dispatch_global_concurrency_cap(monkeypatch):
    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)

    monkeypatch.setattr(workflow, "now", lambda: fixed)

    wf = SchedulerWorkflow({"arrival_order": {}})

    wf.max_concurrency = 2
    wf.max_per_user = 8
    wf.policy_name = "fair"
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    wf.pending = {"alice": ["a1", "a2", "a3"]}
    wf.pending_ids = {"a1", "a2", "a3"}
    wf.job_user = {"a1": "alice", "a2": "alice", "a3": "alice"}

    wf.enqueued_at = {"a1": t0, "a2": t0, "a3": t0}
    wf.resume_pending = {}
    wf.last_user = None
    wf.running = {"a1"}
    wf.running_per_user = {"alice": 1}

    assert wf._pick_next() is not None

    wf.running = {"a1", "a2"}
    wf.running_per_user = {"alice": 2}

    assert wf._pick_next() is None

    # A held-slot resume does not consume another slot.
    wf.resume_pending = {"a1": t0}

    assert wf._pick_next() is None


def _dispatch_order(wf) -> list[str]:
    dispatched = []

    while True:
        c = wf._pick_next()

        if c is None:
            break

        kind, u, jid = c

        wf.last_user = u

        if kind == "resume":
            wf.resume_pending.pop(jid, None)
        else:
            wf._dequeue_new(jid, u)
            wf.running.add(jid)
            wf.running_per_user[u] = wf.running_per_user.get(u, 0) + 1
            dispatched.append(jid)

    return dispatched


def test_fifo_vs_fair_dispatch_ordering(monkeypatch):
    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)

    monkeypatch.setattr(workflow, "now", lambda: fixed)

    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def fresh(policy_name: str):
        wf = SchedulerWorkflow({"arrival_order": {}})

        wf.max_concurrency = 8
        wf.max_per_user = 8
        wf.policy_name = policy_name
        wf.pending = {"alice": ["a1", "a2"], "bob": ["b1"]}
        wf.pending_ids = {"a1", "a2", "b1"}
        wf.job_user = {"a1": "alice", "a2": "alice", "b1": "bob"}
        wf.enqueued_at = {
            "a1": t0,
            "a2": t0 + timedelta(seconds=1),
            "b1": t0 + timedelta(seconds=2),
        }
        wf.resume_pending = {}
        wf.running = set()
        wf.running_per_user = {}
        wf.last_user = None

        return wf

    assert _dispatch_order(fresh("fifo")) == ["a1", "a2", "b1"], (
        "FIFO must be globally oldest-first"
    )
    assert _dispatch_order(fresh("fair")) == ["a1", "b1", "a2"], (
        "Fair must round-robin across users (oldest within user)"
    )


def test_rejected_submission_stays_rejected_after_rollover(monkeypatch):
    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    scheduler = SchedulerWorkflow({"queue_limit": 1, "arrival_order": {}})
    rejected = models.JobSpec("j2", "bob")

    monkeypatch.setattr(workflow, "now", lambda: now)
    monkeypatch.setattr(scheduler, "_run_scheduler_activity", AsyncMock())
    asyncio.run(scheduler.submit(models.JobSpec("j1", "alice")))
    asyncio.run(scheduler.submit(rejected))
    scheduler._forget("j1")

    restored = SchedulerWorkflow(scheduler._snapshot())

    monkeypatch.setattr(restored, "_run_scheduler_activity", AsyncMock())
    asyncio.run(restored.submit(rejected))

    assert restored.admission["j2"] == "rejected"
    assert restored.rejected_total == 1
    assert not restored.pending_ids


def test_resume_before_run_uses_snapshot_and_ignores_unknown_jobs(monkeypatch):
    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    wf = SchedulerWorkflow(
        {"job_specs": {"j1": {"job_id": "j1", "tenant_id": "carol"}}}
    )

    monkeypatch.setattr(workflow, "now", lambda: now)
    asyncio.run(wf.job_resumed("j1"))
    asyncio.run(wf.job_resumed("ghost"))

    assert wf.resume_pending == {"j1": now}
    assert wf.job_user == {"j1": "carol"}
