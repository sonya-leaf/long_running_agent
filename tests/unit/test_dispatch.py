import asyncio
from datetime import datetime, timedelta, timezone

from temporalio import workflow

from src import models
from src.orchestration.scheduler import SchedulerWorkflow


def test_scheduler_bound_admission_evicts_rejected():
    """Rejected jobs must NOT accumulate forever in SchedulerWorkflow.admission: the
    admission/rejected bookkeeping is bounded (oldest rejected evicted beyond a cap),
    while the durable rejected_total counter keeps counting rejections."""
    wf = SchedulerWorkflow()
    wf.queue_limit = 0
    wf.max_concurrency = 0  # cap = 0 + 0 + 1000
    cap = 1000
    for i in range(cap + 50):
        jid = f"rej-{i}"
        wf.admission[jid] = "rejected"
        wf.rejected_ids[jid] = True
    wf._bound_admission()
    assert len(wf.admission) <= cap
    assert len(wf.rejected_ids) <= cap
    # the OLDEST rejected entries were evicted first
    assert "rej-0" not in wf.admission and "rej-0" not in wf.rejected_ids
    assert f"rej-{cap + 49}" in wf.admission
    # admitted entries are preserved (they are active; pruned on completion)
    wf.admission["active-1"] = "admitted"
    wf.admission["active-2"] = "admitted"
    wf._bound_admission()
    assert wf.admission.get("active-1") == "admitted"
    assert wf.admission.get("active-2") == "admitted"


def test_pick_next_unified_fair_no_resume_starvation(monkeypatch):
    """New and resumed jobs share one fair round-robin, so a user's resume flow
    cannot starve another user's new jobs — bob's new job is dispatched between
    alice's resumes, and within a user the oldest candidate wins (aging)."""

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: fixed)
    wf = SchedulerWorkflow()
    wf.max_concurrency = 4
    wf.max_per_user = 2
    wf.policy_name = "fair"
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    # alice has 2 resumes (released slots), bob has 1 new job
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
        wf.last_user = u  # dispatch updates the round-robin position
        if kind == "resume":
            wf.resume_pending.pop(jid, None)
        else:
            wf.pending[u].remove(jid)
            if not wf.pending[u]:
                wf.pending.pop(u, None)
        return c

    p1, p2, p3 = _pick(), _pick(), _pick()
    # round-robin across the combined pool: alice-resume, bob-new, alice-resume
    assert p1 == ("resume", "alice", "a1")
    assert p2 == ("new", "bob", "b1")  # bob's new job is NOT starved
    assert p3 == ("resume", "alice", "a2")  # oldest-first within a user (aging)
    # a user at its per-user cap is skipped (no slot monopolization)
    wf.pending = {"bob": ["b1"]}
    wf.resume_pending = {}
    wf.job_user = {"b1": "bob"}
    wf.enqueued_at = {"b1": t0}
    wf.running_per_user = {"alice": 2}
    wf.last_user = None
    assert wf._pick_next() == ("new", "bob", "b1")


def test_dispatch_dequeues_new_job_exactly_once(monkeypatch):
    """Dispatch removes a job from `pending` before starting it, preventing a
    second selection of the same job."""

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: fixed)
    wf = SchedulerWorkflow()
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

    # Mirror the real `_dispatch` loop: pick, then dequeue a NEW job via the same
    # pure helper `_dispatch` uses, until the picker returns None.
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
            wf._dequeue_new(jid, u)  # exactly what `_dispatch` now does
            wf.running.add(jid)
            wf.running_per_user[u] = wf.running_per_user.get(u, 0) + 1
            dispatched.append(jid)

    # Every queued job is picked and dequeued EXACTLY once (no double-start).
    assert sorted(dispatched) == ["a1", "a2", "b1"]
    assert len(dispatched) == len(set(dispatched))
    assert wf.pending == {} and wf.pending_ids == set()
    # And once drained, the picker returns None instead of re-picking a dequeued job.
    assert wf._pick_next() is None


def test_dispatch_global_concurrency_cap(monkeypatch):
    """The picker respects global concurrency even when users have headroom."""

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: fixed)
    wf = SchedulerWorkflow()
    wf.max_concurrency = 2
    wf.max_per_user = 8  # per-user cap is LARGER than the global cap
    wf.policy_name = "fair"
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    wf.pending = {"alice": ["a1", "a2", "a3"]}
    wf.pending_ids = {"a1", "a2", "a3"}
    wf.job_user = {"a1": "alice", "a2": "alice", "a3": "alice"}
    wf.enqueued_at = {"a1": t0, "a2": t0, "a3": t0}
    wf.resume_pending = {}
    wf.last_user = None
    # One slot free of max_concurrency=2 -> one more dispatch is allowed.
    wf.running = {"a1"}
    wf.running_per_user = {"alice": 1}
    assert wf._pick_next() is not None
    # Now at the global cap -> the picker must refuse (no over-dispatch).
    wf.running = {"a1", "a2"}
    wf.running_per_user = {"alice": 2}
    assert wf._pick_next() is None
    # A held-slot resume is NOT gated by the global cap (granted in the pre-pass).
    wf.resume_pending = {"a1": t0}
    assert (
        wf._pick_next() is None
    )  # a1 holds its slot; released-slot resumes still need a slot


def _dispatch_order(wf) -> list[str]:
    """Mirror _dispatch's selection loop using the real _pick_next: pick, then dequeue
    a NEW job (or drop a resume) exactly as _dispatch does, until nothing is left."""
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
    """The real _dispatch selection (via _pick_next) must differ by policy on the same
    queued workload. Arrival order a1, a2, b1 (user A: a1,a2; user B: b1):
      - FIFO picks the globally oldest task: a1, a2, b1.
      - Fair round-robins across users (oldest within a user): a1, b1, a2."""

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: fixed)
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def fresh(policy_name: str):
        wf = SchedulerWorkflow()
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


def test_scheduler_submit_does_not_reject_uninitialized_queue_limit(monkeypatch):
    """A submit must never be REJECTED just because queue_limit is 0: before run()
    sets _ready the submit is buffered (deferred, replayed after init); once ready,
    the queue-limit guard is skipped for an uninitialized limit so the job is
    admitted."""

    monkeypatch.setattr(
        workflow, "now", lambda: datetime(2026, 1, 2, tzinfo=timezone.utc)
    )
    spec = models.JobSpec(job_id="j1", tenant_id="alice", job_class="short")

    # (1) not ready -> submit is buffered, never rejected against empty state
    wf = SchedulerWorkflow()
    wf._ready = False
    asyncio.run(wf.submit(spec))
    assert wf._deferred == [("submit", (spec,))], "pre-init submit must be buffered"
    assert "j1" not in wf.job_specs
    assert wf.rejected_total == 0

    # (2) ready + queue_limit still 0 -> guard skipped, job admitted (not rejected)
    wf2 = SchedulerWorkflow()
    wf2._ready = True
    wf2.queue_limit = 0  # not yet configured by run()
    wf2.max_concurrency = 8
    wf2.max_per_user = 8
    asyncio.run(wf2.submit(spec))
    assert "j1" in wf2.job_specs, "uninitialized queue_limit must NOT reject"
    assert wf2.rejected_total == 0
    assert wf2.admission["j1"] == "admitted"


def test_scheduler_signal_deferral_and_user_recovery(monkeypatch):
    """Stateful signals that race workflow start / continue_as_new (before run()
    sets _ready) must be buffered and replayed, never dropped against half-initialized
    state. A job_resumed for an active job whose job_user mapping was lost must
    recover the tenant from job_specs so it is not orphaned."""

    monkeypatch.setattr(
        workflow, "now", lambda: datetime(2026, 1, 2, tzinfo=timezone.utc)
    )

    # (1) not ready yet -> signal buffered, not processed against empty state
    wf = SchedulerWorkflow()
    wf._ready = False
    asyncio.run(wf.job_resumed("j1"))
    assert wf._deferred == [("job_resumed", ("j1",))], (
        "pre-init signal must be buffered"
    )
    assert "j1" not in wf.resume_pending

    # (2) ready + job_user lost + job_specs has the job -> recover + grantable
    wf2 = SchedulerWorkflow()
    wf2._ready = True
    wf2.job_specs = {
        "j1": models.JobSpec(job_id="j1", tenant_id="carol", job_class="long")
    }
    asyncio.run(wf2.job_resumed("j1"))
    assert "j1" in wf2.resume_pending
    assert wf2.job_user["j1"] == "carol", "user must be recovered from job_specs"

    # (3) ready + job unknown (already forgotten/terminal) -> drop, never orphan
    wf3 = SchedulerWorkflow()
    wf3._ready = True
    asyncio.run(wf3.job_resumed("ghost"))
    assert "ghost" not in wf3.resume_pending
