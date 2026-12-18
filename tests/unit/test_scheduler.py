import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from temporalio import workflow

from src import models
from src.models import JobSpec
from src.orchestration.scheduler import SchedulerWorkflow


def test_scheduler_forget_bounds_state():
    wf = SchedulerWorkflow()
    # Simulate a long series of submitted + completed jobs across many tenants,
    # tracking per-tenant running counts that must not leave zero residue.
    for i in range(1000):
        jid = f"job-{i}"
        user = f"tenant-{i % 100}"
        wf.job_specs[jid] = models.JobSpec(job_id=jid, tenant_id=user)
        wf.job_user[jid] = user
        wf.job_mode[jid] = "done"  # job completed
        wf.enqueued_at[jid] = None
        wf.deadline_by_job[jid] = None
        wf.resume_pending[jid] = None
        wf.pending_ids.add(jid)
        wf.pending.setdefault(user, []).append(jid)
        wf.running.add(jid)
        wf.running_per_user[user] = wf.running_per_user.get(user, 0) + 1
        wf.admitted_total += 1
        wf._decrement(jid)  # job finishes running -> slot released
        wf._forget(jid)  # job pruned from operational state
        wf.completed_total += 1
    # Operational state is fully bounded: no residue from any of the 1000 completed
    # jobs, and no zero tenant counters remain in running_per_user. Only the scalar
    # aggregate counters grow (constant-size state regardless of jobs/tenants seen).
    assert wf.job_specs == {}
    assert wf.job_user == {}
    assert wf.job_mode == {}
    assert wf.enqueued_at == {}
    assert wf.deadline_by_job == {}
    assert wf.resume_pending == {}
    assert wf.pending_ids == set()
    assert wf.pending == {}
    assert wf.running == set()
    assert wf.running_per_user == {}
    assert wf.admitted_total == 1000
    assert wf.completed_total == 1000
    # A snapshot taken at this quiescent point carries NO historical job/tenant IDs.
    snap = wf._snapshot()
    for key in (
        "job_specs",
        "job_user",
        "job_mode",
        "pending",
        "resume_pending",
        "running",
        "running_per_user",
        "pending_ids",
    ):
        assert snap[key] in ({}, [], set()), f"snapshot should be empty for {key}"


def test_scheduler_deadline_of_fallback(monkeypatch):
    fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: fixed)
    wf = SchedulerWorkflow()
    wf.wcfg = models.WorkflowConfig(default_deadline_seconds=30)
    # Use the durable default for a malformed deadline.
    bad = models.JobSpec(job_id="j", tenant_id="u", deadline_iso="not-a-date")
    dl = wf._deadline_of(bad)
    assert dl == fixed + timedelta(seconds=30)
    # A valid timezone-aware deadline is parsed and used.
    future = (fixed + timedelta(hours=1)).isoformat()
    ok = models.JobSpec(job_id="j", tenant_id="u", deadline_iso=future)
    assert wf._deadline_of(ok) == fixed + timedelta(hours=1)


def test_scheduler_snapshot_restore_roundtrip():
    """continue_as_new must preserve queue, active jobs, deadlines, counters and
    the round-robin position across a rollover."""

    wf = SchedulerWorkflow()
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    spec = models.JobSpec(
        job_id="j1", tenant_id="u1", job_class="short", max_loop_iterations=3
    )
    wf.job_specs["j1"] = spec
    wf.job_user["j1"] = "u1"
    wf.pending["u1"] = ["j1"]
    wf.pending_ids = {"j1"}
    wf.enqueued_at["j1"] = t0
    wf.deadline_by_job["j1"] = t0 + timedelta(hours=1)
    wf.wcfg = models.WorkflowConfig(default_deadline_seconds=30)
    wf.task_queue = "research-agent"
    wf.admitted_total = 5
    wf.completed_total = 3
    wf.rollover_count = 2
    wf.max_concurrency = 4
    wf.max_per_user = 2
    wf.running = {"r1"}
    wf.running_per_user = {"u2": 1}
    wf.last_user = "u1"
    wf.resume_pending["j2"] = t0
    wf.cancel_requested["j3"] = "user"
    wf.admission["j1"] = "admitted"
    snap = wf._snapshot()

    wf2 = SchedulerWorkflow()
    wf2._restore(snap)
    assert wf2.policy_name == "fifo"
    assert wf2.job_specs["j1"].job_id == "j1" and wf2.job_specs["j1"].tenant_id == "u1"
    assert wf2.pending == {"u1": ["j1"]} and wf2.pending_ids == {"j1"}
    assert (
        wf2.admitted_total == 5 and wf2.completed_total == 3 and wf2.rollover_count == 2
    )
    assert (
        wf2.running == {"r1"}
        and wf2.running_per_user == {"u2": 1}
        and wf2.last_user == "u1"
    )
    assert wf2.max_concurrency == 4 and wf2.max_per_user == 2
    assert wf2.resume_pending["j2"] == t0
    assert wf2.enqueued_at["j1"] == t0 and wf2.deadline_by_job["j1"] == t0 + timedelta(
        hours=1
    )
    assert wf2.cancel_requested == {"j3": "user"} and wf2.admission == {
        "j1": "admitted"
    }
    # The durable WorkflowConfig and task queue survive a rollover (determinism).
    assert wf2.wcfg.default_deadline_seconds == 30
    assert wf2.task_queue == "research-agent"
    # The restored scheduler is dispatchable (a queued job + a resume request).
    assert wf2._dispatchable() is True


def test_scheduler_active_total_counts_waiting():
    """Admission bounds all non-terminal work, including a job that released
    its slot to wait for approval still counts toward the queue limit."""
    wf = SchedulerWorkflow()
    # In real operation every admitted non-terminal job lives in job_specs until it
    # reaches a terminal state (queued + running + waiting alike).
    wf.job_specs = {
        "q1": models.JobSpec(job_id="q1", tenant_id="a"),  # queued
        "w1": models.JobSpec(job_id="w1", tenant_id="a"),  # waiting (released slot)
        "r1": models.JobSpec(job_id="r1", tenant_id="a"),  # running
    }
    wf.pending = {"a": ["q1"]}
    wf.pending_ids = {"q1"}
    wf.job_mode = {"w1": "waiting", "r1": "running"}
    wf.running = {"r1"}
    wf.job_user = {"q1": "a", "w1": "a", "r1": "a"}
    # queued + running + waiting = 3 non-terminal jobs
    assert wf._active_total() == 3
    assert wf._pending_total() == 1  # only the queued one
    assert wf._waiting_count() == 1


def test_scheduler_restore_fresh_start_dict():
    """ensure_scheduler passes a fresh-state dict; _restore must handle it (empty
    operational state, no crash)."""
    wf = SchedulerWorkflow()
    wf._restore(
        {
            "__scheduler_state": True,
            "policy": "fair",
            "max_concurrency": 3,
            "max_per_user": 1,
            "queue_limit": 20,
        }
    )
    assert wf.policy_name == "fair" and wf.max_concurrency == 3
    assert wf.pending == {} and wf.running == set() and wf.completed_total == 0


def test_scheduler_job_done_is_idempotent(monkeypatch):
    """A duplicated job_done signal must not double-count completed work or release
    the same slot twice (internal signals are at-least-once across restarts)."""

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: fixed)
    wf = SchedulerWorkflow()
    wf._ready = True
    wf.job_specs["j1"] = models.JobSpec(job_id="j1", tenant_id="u1")
    wf.job_user["j1"] = "u1"
    wf.job_mode["j1"] = "running"
    wf.running = {"j1"}
    wf.running_per_user = {"u1": 1}

    asyncio.run(wf.job_done("j1"))
    asyncio.run(wf.job_done("j1"))  # duplicate delivery
    assert wf.completed_total == 1
    assert wf.running == set() and wf.running_per_user == {}
    assert "j1" not in wf.job_specs


def test_round_robin_cursor_survives_drained_tenant(monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: now)
    scheduler = SchedulerWorkflow()
    scheduler.max_concurrency = scheduler.max_per_user = 1
    scheduler.policy_name = "fair"
    scheduler.pending = {"alice": ["a"], "carol": ["c"]}
    scheduler.last_user = "bob"
    assert scheduler._pick_next() == ("new", "carol", "c")


def test_approved_job_waiting_for_a_slot_counts_as_queued(monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: now)
    scheduler = SchedulerWorkflow()
    scheduler.job_user["j"] = "alice"
    scheduler.job_mode["j"] = "waiting"
    scheduler.resume_pending["j"] = now - timedelta(seconds=3)
    snapshot = scheduler.get_load()
    assert snapshot.queued_total == 1
    assert snapshot.queue_per_user == {"alice": 1}
    assert snapshot.waiting_total == snapshot.running_total == 0
    assert snapshot.oldest_queued_age_seconds == 3


@pytest.mark.parametrize("policy", ["fifo", "fair"])
def test_simultaneous_arrivals_follow_signal_order_through_rollover(
    monkeypatch, policy
):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: now)
    scheduler = SchedulerWorkflow()
    scheduler.policy_name = policy
    scheduler.max_concurrency = scheduler.max_per_user = 1
    scheduler._ready = True
    for jid in ("z", "b", "a"):
        asyncio.run(scheduler.submit(JobSpec(jid, "alice")))
    restored = SchedulerWorkflow()
    restored._restore(scheduler._snapshot())
    assert restored._pick_next() == ("new", "alice", "z")
    restored._forget("z")
    assert restored._pick_next() == ("new", "alice", "b")
    assert "z" not in restored.arrival_order


def test_new_deadline_expires_while_dispatch_is_suspended(monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: now)
    scheduler = SchedulerWorkflow()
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
