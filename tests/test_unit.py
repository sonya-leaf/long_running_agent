import asyncio
import math

from src import metrics, models, workflows


def test_swagger_request_examples_match_readme():
    from src.api_server import CreateJobRequest, EventRequest

    create = CreateJobRequest.model_json_schema()["example"]
    assert create == {
        "tenant_id": "alice",
        "idempotency_key": "review-1",
        "request": "Evaluation methods for retrieval augmented generation",
        "max_loop_iterations": 3,
    }

    event = EventRequest.model_json_schema()["example"]
    assert event == {
        "event_id": "approve-1",
        "event_type": "approval",
        "payload": {
            "approval_id": "<pending_approval_id>",
            "decision": "approve",
        },
    }


def test_metrics_compute():
    jobs = [
        {
            "tenant_id": "a",
            "job_class": "short",
            "created_iso": "2026-01-01T00:00:00+00:00",
            "started_iso": "2026-01-01T00:00:01+00:00",
            "completed_iso": "2026-01-01T00:00:02+00:00",
            "status": "SUCCEEDED",
        },
        {
            "tenant_id": "b",
            "job_class": "short",
            "created_iso": "2026-01-01T00:00:00+00:00",
            "started_iso": "2026-01-01T00:00:03+00:00",
            "completed_iso": "2026-01-01T00:00:05+00:00",
            "status": "SUCCEEDED",
        },
        {
            "tenant_id": "a",
            "job_class": "long",
            "created_iso": "2026-01-01T00:00:00+00:00",
            "started_iso": "",
            "completed_iso": "",
            "status": "REJECTED",
        },
    ]
    m = metrics.compute_metrics(jobs)
    assert m["overall"]["n"] == 3
    assert m["overall"]["succeeded"] == 2
    assert m["overall"]["rejected"] == 1
    assert m["by_group"]["a:short"]["wait_p50"] == 1.0
    # rejected jobs are not "processed work", so alice's share is 1 of 2 completed
    assert math.isclose(m["completed_job_share_by_user"]["a"], 0.5, rel_tol=1e-6)
    assert math.isclose(m["completed_job_share_by_user"]["b"], 0.5, rel_tol=1e-6)
    # processed_work_share is a separate resource-fairness metric based on
    # actual activity seconds, not job counts. With 2 vs 8 work units the
    # shares are 0.2 / 0.8.
    work = {"a": {"work_seconds": 2.0}, "b": {"work_seconds": 8.0}}
    m2 = metrics.compute_metrics(jobs, work_by_user=work)
    assert math.isclose(m2["processed_work_share_by_user"]["a"], 0.2, rel_tol=1e-6)
    assert math.isclose(m2["processed_work_share_by_user"]["b"], 0.8, rel_tol=1e-6)
    assert sum(m2["processed_work_share_by_user"].values()) == 1.0


def test_percentile():
    assert metrics.pct([1, 2, 3, 4], 0.5) == 2.5
    assert metrics.pct([], 0.5) is None


def test_registry_event_dedup_global_and_consistency(tmp_path):
    """event_id is globally unique: cross-job reuse or a changed envelope is a
    conflict; an identical redelivery is allowed and keeps the dedup table and the
    delivery log consistent (delivery_count == number of delivery rows)."""
    from src.registry import JobRegistry

    reg = JobRegistry(tmp_path / "r.db")
    iso = "2026-01-01T00:00:00+00:00"
    d1 = reg.log_event("E1", "job1", "approval", {"a": 1}, iso, "approved")
    # identical redelivery -> allowed, dedup row stays 1, delivery rows become 2
    d2 = reg.log_event("E1", "job1", "approval", {"a": 1}, iso, "deduplicated")
    assert d1 != d2
    ev = reg.get_events("job1")
    assert len([e for e in ev if e["event_id"] == "E1"]) == 1  # one dedup row
    assert [e for e in ev if e["event_id"] == "E1"][0]["delivery_count"] == 2
    assert (
        len([r for r in reg.get_event_deliveries("job1") if r["event_id"] == "E1"]) == 2
    )
    # dedup table and delivery log are consistent after update_delivery_outcome
    reg.update_delivery_outcome(d1, "approved")
    reg.update_delivery_outcome(d2, "deduplicated")
    outs = [
        r["outcome"] for r in reg.get_event_deliveries("job1") if r["event_id"] == "E1"
    ]
    assert outs == ["approved", "deduplicated"]
    # count_redeliveries reflects the one redelivery
    assert reg.count_redeliveries() == 1


def test_register_event_atomic_conflict_and_dedup(tmp_path):
    """register_event performs the conflict check, the canonical events insert and
    the delivery-log append in ONE SQLite transaction: once an event_id is bound to
    a job, a reuse with a different job/envelope is rejected (never signaled) and
    adds no delivery row, while an identical redelivery is deduplicated."""
    from src.registry import JobRegistry

    reg = JobRegistry(tmp_path / "r.db")
    iso = "2026-01-01T00:00:00+00:00"
    status, d1, prev, _ = reg.register_event("E1", "job1", "approval", {"a": 1}, iso)
    assert status == "new" and d1 is not None and prev is None
    # identical redelivery while the first is still pending -> 'redelivery' with prev
    status, d2, prev, _ = reg.register_event("E1", "job1", "approval", {"a": 1}, iso)
    assert status == "redelivery" and d2 != d1 and prev == "delivering"
    # cross-job reuse -> conflict, no new delivery row
    status, did, prev, _ = reg.register_event("E1", "job2", "approval", {"a": 1}, iso)
    assert status == "conflict_cross_job" and did is None
    # same job, changed envelope -> conflict
    status, did, prev, _ = reg.register_event("E1", "job1", "approval", {"a": 2}, iso)
    assert status == "conflict_envelope_mismatch" and did is None
    status, did, prev, _ = reg.register_event("E1", "job1", "cancel", {}, iso)
    assert status == "conflict_envelope_mismatch" and did is None
    # exactly the one canonical dedup row and the two (new + redelivery) deliveries
    ev = reg.get_events("job1")
    assert len([e for e in ev if e["event_id"] == "E1"]) == 1
    assert [e for e in ev if e["event_id"] == "E1"][0]["delivery_count"] == 2
    assert (
        len([r for r in reg.get_event_deliveries("job1") if r["event_id"] == "E1"]) == 2
    )


def test_register_event_atomic_concurrent_same_event_id(tmp_path):
    """Concurrent registration of one event_id for different jobs has one winner;
    the rest are cross-job conflicts and are not delivered."""
    import threading

    from src.registry import JobRegistry

    reg = JobRegistry(tmp_path / "r.db")
    iso = "2026-01-01T00:00:00+00:00"
    results = []

    def worker(i):
        results.append(reg.register_event("CE", f"job-{i}", "approval", {"a": 1}, iso))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    statuses = [r[0] for r in results]
    assert statuses.count("new") == 1, statuses
    assert statuses.count("conflict_cross_job") == len(statuses) - 1
    # only one canonical row and one delivery (the loser was never delivered)
    assert len(reg.get_events("job-0")) + sum(1 for r in results if r[0] != "new") >= 1
    deliveries = reg.get_event_deliveries()
    assert len([d for d in deliveries if d["event_id"] == "CE"]) == 1, deliveries


def test_register_event_awaiting_approval_canonical_on_redelivery(tmp_path):
    """A premature approval must keep its awaiting_approval=False on every redelivery
    (client HTTP retry OR outbox relay), even if the caller recomputes it as True
    later. register_event preserves awaiting_approval from the first
    registration of an event_id and re-uses that value verbatim on redeliveries."""
    from src.registry import JobRegistry

    reg = JobRegistry(tmp_path / "r.db")
    iso = "2026-01-01T00:00:00+00:00"
    # first submission while the job is NOT awaiting -> awaiting_approval=False
    st, d1, prev, aa = reg.register_event(
        "PA", "job1", "approval", {"a": 1}, iso, awaiting_approval=False
    )
    assert st == "new" and aa is False
    # client retry of the SAME event_id after the job reached WAITING_EVENT: the
    # caller recomputes awaiting_approval=True, but the registry must keep False.
    st, d2, prev, aa = reg.register_event(
        "PA", "job1", "approval", {"a": 1}, iso, awaiting_approval=True
    )
    assert st == "redelivery" and d2 != d1 and prev == "delivering"
    assert aa is False, "canonical awaiting_approval must be preserved, not recomputed"
    # every delivery row for this event_id carries the canonical False
    for d in [x for x in reg.get_event_deliveries("job1") if x["event_id"] == "PA"]:
        assert d["awaiting_approval"] == 0, d
    # and the canonical events row does too
    ev = [e for e in reg.get_events("job1") if e["event_id"] == "PA"][0]
    assert ev["awaiting_approval"] == 0, ev


class _FakeTemporalClient:
    """Minimal stand-in for the outbox relay: controllable try_signal / get_event_result."""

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
    import asyncio

    from src import models as m
    from src.api_server import _relay_once
    from src.registry import JobRegistry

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
    reg.update_status("job1", m.JobState.RUNNING.value)
    reg.log_event("E1", "job1", "approval", {"a": 1}, "", "delivering")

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
    import asyncio

    from src import models as m
    from src.api_server import _relay_once
    from src.registry import JobRegistry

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
    reg.update_status("job1", m.JobState.WAITING_EVENT.value)
    did = reg.log_event("E1", "job1", "approval", {"a": 1}, "", "delivering")

    fake = _FakeTemporalClient(delivered=True, outcome="approved")
    progressed = asyncio.run(_relay_once(fake, reg))
    assert progressed
    assert not reg.pending_deliveries(), (
        "outbox must be empty after a confirmed delivery"
    )
    outs = [r["outcome"] for r in reg.get_event_deliveries() if r["id"] == did]
    assert outs == ["approved"]


def test_max_steps_enforced():
    # Instantiate without the constructor, which touches the workflow event loop.
    wf = object.__new__(workflows.ResearchJobWorkflow)
    wf.steps_executed = 0
    # The cap comes from the durable workflow config passed at creation; workflow
    # code never reads process settings (that is not sandbox-safe).
    wf.cfg = models.WorkflowConfig(max_steps=3)
    for _ in range(3):
        wf._count_step()
    assert wf.steps_executed == 3
    try:
        wf._count_step()
        assert False, "expected _StepsExceeded"
    except workflows._StepsExceeded:
        pass
    assert wf.steps_executed == 3  # refused steps never started


def _sch():
    # SchedulerWorkflow.__init__ does not touch the workflow event loop, so it is
    # safe to instantiate directly in a unit test.
    return workflows.SchedulerWorkflow()


def test_scheduler_forget_bounds_state():
    wf = _sch()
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
    from datetime import datetime, timedelta, timezone

    fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: fixed)
    wf = workflows.SchedulerWorkflow()
    wf.wcfg = models.WorkflowConfig(default_deadline_seconds=30)
    # A malformed deadline falls back to the durable default instead of crashing/stranding.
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
    from datetime import datetime, timedelta, timezone

    wf = workflows.SchedulerWorkflow()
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

    wf2 = workflows.SchedulerWorkflow()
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
    wf = workflows.SchedulerWorkflow()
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
    wf = workflows.SchedulerWorkflow()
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


def _http_status_error(code: int):
    import httpx

    req = httpx.Request("GET", "http://example.com")
    resp = httpx.Response(code, request=req)
    return httpx.HTTPStatusError(f"status {code}", request=req, response=resp)


def test_classify_http_error_matrix():
    """Network errors, 408, 429 and 5xx retry; other 4xx errors do not."""
    import httpx

    from src import agent

    assert agent.classify_http_error(_http_status_error(400)) is agent.PermanentError
    assert agent.classify_http_error(_http_status_error(401)) is agent.PermanentError
    assert agent.classify_http_error(_http_status_error(403)) is agent.PermanentError
    assert agent.classify_http_error(_http_status_error(404)) is agent.PermanentError
    # rate limiting + server errors -> retry
    assert agent.classify_http_error(_http_status_error(408)) is agent.TransientError
    assert agent.classify_http_error(_http_status_error(429)) is agent.TransientError
    assert agent.classify_http_error(_http_status_error(500)) is agent.TransientError
    assert agent.classify_http_error(_http_status_error(503)) is agent.TransientError
    # network / transport failures -> retry
    assert (
        agent.classify_http_error(httpx.ConnectError("refused")) is agent.TransientError
    )
    assert (
        agent.classify_http_error(httpx.TimeoutException("timed out"))
        is agent.TransientError
    )
    assert agent.classify_http_error(httpx.NetworkError("down")) is agent.TransientError


def test_real_llm_error_classification_mocked(monkeypatch):
    """A real-API 429/5xx on the LLM path surfaces as a RETRYABLE TransientError; a
    400/401/403/404 surfaces as a PERMANENT (non-retryable) error, using mocked HTTP
    responses (no real network)."""
    import dataclasses as _dc

    import httpx

    from src import agent

    monkeypatch.setattr(
        agent, "SETTINGS", _dc.replace(agent.SETTINGS, llm_api_key="test-key")
    )
    llm = agent.OpenAILLM()

    async def _mocked_post(url, headers, json, *, status=200, exc=None):
        if exc is not None:
            raise exc
        return httpx.Response(
            status,
            request=httpx.Request("POST", url),
            json={"choices": [{"message": {"content": "{}"}}], "usage": {}},
        )

    async def _run(code, exc=None):
        monkeypatch.setattr(
            llm, "_post", lambda *a, **k: _mocked_post(*a, **k, status=code, exc=exc)
        )
        try:
            await llm._chat("sys", "user")
            return None
        except Exception as e:
            return type(e)

    assert asyncio.run(_run(429)) is agent.TransientError
    assert asyncio.run(_run(500)) is agent.TransientError
    assert asyncio.run(_run(503)) is agent.TransientError
    assert asyncio.run(_run(400)) is agent.PermanentError
    assert asyncio.run(_run(401)) is agent.PermanentError
    assert asyncio.run(_run(403)) is agent.PermanentError
    assert asyncio.run(_run(404)) is agent.PermanentError
    assert (
        asyncio.run(_run(200, exc=httpx.ConnectError("refused")))
        is agent.TransientError
    )


def test_real_search_error_classification_mocked(monkeypatch):
    """Network/transport failures on the arxiv search path are TRANSIENT (retried);
    a 4xx is PERMANENT (no retry), via mocked HTTP."""
    import httpx

    from src import agent

    tool = agent.ArxivSearchTool(rate_limit_seconds=0)

    async def _mocked_get(url, params, *, status=200, exc=None):
        if exc is not None:
            raise exc
        return httpx.Response(status, request=httpx.Request("GET", url))

    async def _run(exc=None, status=200):
        monkeypatch.setattr(
            tool, "_get", lambda *a, **k: _mocked_get(*a, **k, status=status, exc=exc)
        )
        try:
            await tool.search("hello world topic", 1, 0.0)
            return None
        except Exception as e:
            return type(e)

    assert asyncio.run(_run(exc=httpx.ConnectError("refused"))) is agent.TransientError
    assert asyncio.run(_run(exc=httpx.TimeoutException("slow"))) is agent.TransientError
    assert asyncio.run(_run(status=429)) is agent.TransientError
    assert asyncio.run(_run(status=500)) is agent.TransientError
    assert asyncio.run(_run(status=403)) is agent.PermanentError
    assert asyncio.run(_run(status=404)) is agent.PermanentError


def test_search_tool_followup_queries_expand_evidence():
    from src import agent

    tool = agent.SearchTool()
    request = "test topic"
    first = asyncio.run(tool.search(request, 7, 0.0))
    followup = asyncio.run(tool.search(request, 7, 0.0, ["targeted mechanism query"]))
    assert first and followup
    assert {p.id for p in first}.isdisjoint({p.id for p in followup})


def test_event_metrics_split_redeliveries_and_dedup():
    """A single redelivery is counted once as a redelivery (delivery log) and once as
    a deduplicated event (workflow outcome) — the two are distinct and never summed,
    so a redelivery is not double-counted in `duplicate`."""
    em = metrics.event_metrics(
        [
            {"outcome": "approved"},
            {"outcome": "deduplicated"},  # the one redelivery -> dedup outcome
        ],
        redeliveries=1,
        terminal_mutations=0,
    )
    assert em["redeliveries"] == 1
    assert em["deduplicated_events"] == 1
    assert em["duplicate"] == 1  # == deduplicated_events, NOT 1+1=2
    assert em["total"] == 2
    # a redelivery that hits a terminal job is a terminal_event, not a dedup
    em2 = metrics.event_metrics(
        [{"outcome": "ignored_terminal"}, {"outcome": "ignored_terminal"}],
        redeliveries=2,
        terminal_mutations=0,
    )
    assert em2["deduplicated_events"] == 0
    assert em2["terminal_events"] == 2
    assert em2["redeliveries"] == 2


def test_job_snapshot_roundtrip():
    """continue_as_new (bounded job history) must preserve phase, deadline,
    approval/cancel state and completed-step results, so a job resumes WITHOUT
    re-running completed Activities."""
    from datetime import datetime, timezone

    wf = object.__new__(workflows.ResearchJobWorkflow)
    wf.spec = models.JobSpec(job_id="j1", tenant_id="u1", max_loop_iterations=3)
    wf.cfg = models.WorkflowConfig(max_events_per_job=7)
    wf.phase = 4  # draft done
    wf.literature = {"request": "topic", "queries": ["topic"]}
    wf.papers = []
    wf.rw = None
    wf.review_search_round = 1
    wf.report = "# Report: draft"
    wf.report_path = ""
    wf.publication = ""
    wf.state = models.JobState.WAITING_EVENT.value
    wf.error = ""
    wf.approval_decision = "approve"
    wf.cancel_requested = False
    wf.pending_approval = None
    wf.approvals = []
    wf._deadline = datetime(2026, 1, 1, tzinfo=timezone.utc)
    wf.seen_events = {"e1": True, "e2": True}
    wf.event_results = {"e1": {"outcome": "logged"}}
    wf.dup_events = 2
    wf.late_events = 1
    wf.terminal_transitions = 0
    wf.steps_executed = 6
    wf.published = False
    wf._events_since_continue = 9

    snap = wf._snapshot_obj()
    assert snap.phase == 4
    assert snap.report == "# Report: draft"
    assert snap.approval_decision == "approve"
    assert snap.review_search_round == 1

    wf2 = object.__new__(workflows.ResearchJobWorkflow)
    wf2._restore_snapshot(snap)
    assert wf2.spec.job_id == "j1"
    assert wf2.phase == 4
    assert wf2.literature == wf.literature
    assert wf2.report == "# Report: draft"
    assert wf2.state == models.JobState.WAITING_EVENT.value
    assert wf2.approval_decision == "approve"
    assert wf2._deadline == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert wf2.seen_events == {"e1": True, "e2": True}
    assert wf2.event_results == {"e1": {"outcome": "logged"}}
    assert wf2.steps_executed == 6
    assert wf2.review_search_round == 1
    # the rollover resets the history-pressure counter (history was just compacted)
    assert wf2._events_since_continue == 0


def test_job_status_includes_identity_and_awaiting(monkeypatch):
    """The workflow status query must expose the job identity required by the task
    (job_id, tenant_id, creation time, job_class, deadline) and whether the job is
    actually awaiting an approval, not merely in WAITING_EVENT."""
    from datetime import datetime, timezone
    from types import SimpleNamespace

    wf = workflows.ResearchJobWorkflow()
    wf.spec = models.JobSpec(
        job_id="j1",
        tenant_id="u1",
        job_class="long",
        priority=0,
        created_iso="2026-01-01T00:00:00+00:00",
    )
    wf._deadline = datetime(2026, 1, 1, tzinfo=timezone.utc)
    wf.state = models.JobState.WAITING_EVENT.value
    wf.pending_approval = models.ApprovalRequest(
        approval_id="j1:approval:1",
        job_id="j1",
        draft_summary="draft",
        created_iso="2026-01-01T00:00:00+00:00",
    )
    monkeypatch.setattr(
        workflows.workflow, "info", lambda: SimpleNamespace(run_id="run-1")
    )

    st = wf.get_status()
    assert st.created_iso == "2026-01-01T00:00:00+00:00"
    assert st.job_class == "long"
    assert st.tenant_id == "u1"
    assert st.awaiting_approval is True

    # Once a decision is fixed the job is no longer awaiting an approval, even if
    # the state field has not yet advanced past WAITING_EVENT.
    wf.approval_decision = "approve"
    assert wf.get_status().awaiting_approval is False


def test_pending_approval_correlation_is_stable(monkeypatch):
    """A job that rolls over its history (continue_as_new) while waiting must keep
    the same approval_id: the approval request is created once, not regenerated
    with a new timestamp on every resume."""
    from datetime import datetime, timezone

    fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: fixed)
    wf = workflows.ResearchJobWorkflow()
    wf.spec = models.JobSpec(job_id="j1", tenant_id="u1")
    wf.report = "# Draft"
    first = wf._ensure_pending_approval()
    second = wf._ensure_pending_approval()
    assert first is second
    assert first.approval_id == "j1:approval:1"
    assert first.created_iso == fixed.isoformat()


def test_scheduler_job_done_is_idempotent(monkeypatch):
    """A duplicated job_done signal must not double-count completed work or release
    the same slot twice (internal signals are at-least-once across restarts)."""
    from datetime import datetime, timezone

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: fixed)
    wf = _sch()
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


def test_api_status_merges_registry_timestamps():
    """GET /jobs/{id} returns the authoritative workflow state plus the registry's
    observed creation/start/completion timestamps and job identity."""
    from src.api_server import _merge_status

    status = {
        "job_id": "j1",
        "state": "RUNNING",
        "created_iso": "",
        "started_iso": "",
        "completed_iso": "",
        "deadline_iso": "",
    }
    row = {
        "job_id": "j1",
        "created_iso": "2026-01-01T00:00:00+00:00",
        "started_iso": "2026-01-01T00:00:01+00:00",
        "completed_iso": "",
        "deadline_iso": "2026-01-01T00:10:00+00:00",
        "job_class": "short",
        "priority": 0,
    }
    merged = _merge_status(status, row)
    assert merged["state"] == "RUNNING"
    assert merged["created_iso"] == "2026-01-01T00:00:00+00:00"
    assert merged["started_iso"] == "2026-01-01T00:00:01+00:00"
    assert merged["job_class"] == "short"
    assert merged["deadline_iso"] == "2026-01-01T00:10:00+00:00"


def test_scheduler_bound_admission_evicts_rejected():
    """Rejected jobs must NOT accumulate forever in SchedulerWorkflow.admission: the
    admission/rejected bookkeeping is bounded (oldest rejected evicted beyond a cap),
    while the durable rejected_total counter keeps counting rejections."""
    wf = _sch()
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
    from datetime import datetime, timedelta, timezone

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: fixed)
    wf = _sch()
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
    from datetime import datetime, timedelta, timezone

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: fixed)
    wf = _sch()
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
    from datetime import datetime, timezone

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: fixed)
    wf = _sch()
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
    from datetime import datetime, timedelta, timezone

    fixed = datetime(2026, 1, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(workflows, "_now", lambda: fixed)
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def fresh(policy_name: str):
        wf = _sch()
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
    import asyncio as _asyncio
    from datetime import datetime, timezone

    from src import models

    monkeypatch.setattr(
        workflows, "_now", lambda: datetime(2026, 1, 2, tzinfo=timezone.utc)
    )
    spec = models.JobSpec(job_id="j1", tenant_id="alice", job_class="short")

    # (1) not ready -> submit is buffered, never rejected against empty state
    wf = _sch()
    wf._ready = False
    _asyncio.run(wf.submit(spec))
    assert wf._deferred == [("submit", (spec,))], "pre-init submit must be buffered"
    assert "j1" not in wf.job_specs
    assert wf.rejected_total == 0

    # (2) ready + queue_limit still 0 -> guard skipped, job admitted (not rejected)
    wf2 = _sch()
    wf2._ready = True
    wf2.queue_limit = 0  # not yet configured by run()
    wf2.max_concurrency = 8
    wf2.max_per_user = 8
    _asyncio.run(wf2.submit(spec))
    assert "j1" in wf2.job_specs, "uninitialized queue_limit must NOT reject"
    assert wf2.rejected_total == 0
    assert wf2.admission["j1"] == "admitted"


def test_scheduler_signal_deferral_and_user_recovery(monkeypatch):
    """Stateful signals that race workflow start / continue_as_new (before run()
    sets _ready) must be buffered and replayed, never dropped against half-initialized
    state. A job_resumed for an active job whose job_user mapping was lost must
    recover the tenant from job_specs so it is not orphaned."""
    import asyncio as _asyncio
    from datetime import datetime, timezone

    from src import models

    monkeypatch.setattr(
        workflows, "_now", lambda: datetime(2026, 1, 2, tzinfo=timezone.utc)
    )

    # (1) not ready yet -> signal buffered, not processed against empty state
    wf = _sch()
    wf._ready = False
    _asyncio.run(wf.job_resumed("j1"))
    assert wf._deferred == [("job_resumed", ("j1",))], (
        "pre-init signal must be buffered"
    )
    assert "j1" not in wf.resume_pending

    # (2) ready + job_user lost + job_specs has the job -> recover + grantable
    wf2 = _sch()
    wf2._ready = True
    wf2.job_specs = {
        "j1": models.JobSpec(job_id="j1", tenant_id="carol", job_class="long")
    }
    _asyncio.run(wf2.job_resumed("j1"))
    assert "j1" in wf2.resume_pending
    assert wf2.job_user["j1"] == "carol", "user must be recovered from job_specs"

    # (3) ready + job unknown (already forgotten/terminal) -> drop, never orphan
    wf3 = _sch()
    wf3._ready = True
    _asyncio.run(wf3.job_resumed("ghost"))
    assert "ghost" not in wf3.resume_pending


def test_bounded_event_state():
    """MAX_EVENTS_PER_JOB caps seen_events and
    event_results so an unbounded event stream does not grow history without limit,
    while cancellation (a durable side effect) and redelivery still work past the cap."""
    import asyncio as _asyncio

    wf = object.__new__(workflows.ResearchJobWorkflow)
    wf.cfg = models.WorkflowConfig(max_events_per_job=3)
    wf.state = models.JobState.RUNNING.value
    wf.seen_events = {}
    wf.event_results = {}
    wf.dup_events = 0
    wf.late_events = 0
    wf.cancel_requested = False
    wf.approval_decision = None
    wf.pending_approval = None
    wf.approvals = []
    wf._events_since_continue = 0

    for i in range(10):
        _asyncio.run(
            wf.submit_event(
                models.ExternalEvent(
                    event_id=f"e{i}", job_id="j", event_type="test_event", payload={}
                )
            )
        )

    # bounded: only the most recent max_events_per_job events are retained
    assert len(wf.seen_events) <= 3
    assert len(wf.event_results) <= 3
    assert "e9" in wf.seen_events and "e0" not in wf.seen_events

    # cancellation still works after the cap (durable side effect, not a recorded result)
    wf.cancel_requested = False
    _asyncio.run(
        wf.submit_event(
            models.ExternalEvent(
                event_id="cancel-x", job_id="j", event_type="cancel", payload={}
            )
        )
    )
    assert wf.cancel_requested is True
    assert len(wf.seen_events) <= 3  # still bounded

    # redelivery of a recent event within the window is still deduplicated
    wf.dup_events = 0
    _asyncio.run(
        wf.submit_event(
            models.ExternalEvent(
                event_id="e9", job_id="j", event_type="test_event", payload={}
            )
        )
    )
    assert wf.dup_events == 1
    assert len(wf.seen_events) <= 3


def test_premature_approval_stays_inert_when_delivered_later():
    """An approval stamped premature at submission (awaiting_approval=False) must be
    rejected as late_approval even if it is delivered later, when the workflow's
    pending_approval would otherwise match. This closes the outbox-replay hazard
    where a premature approval could become a valid approval after the job reaches
    WAITING_EVENT. A genuinely on-time approval (awaiting_approval=True) is still
    accepted."""
    import asyncio as _asyncio

    wf = object.__new__(workflows.ResearchJobWorkflow)
    wf.spec = models.JobSpec(job_id="j1", tenant_id="u1", max_loop_iterations=3)
    wf.cfg = models.WorkflowConfig()
    wf.state = models.JobState.WAITING_EVENT.value
    wf.seen_events = {}
    wf.event_results = {}
    wf.dup_events = 0
    wf.late_events = 0
    wf.cancel_requested = False
    wf.approval_decision = None
    wf.approval_received = False
    wf.approvals = []
    wf.pending_approval = models.ApprovalRequest(
        approval_id="j1:approval:1", job_id="j1", draft_summary="draft", created_iso=""
    )
    wf._events_since_continue = 0

    # Delivered later (e.g. outbox-relayed after a crash), but stamped premature.
    _asyncio.run(
        wf.submit_event(
            models.ExternalEvent(
                event_id="premature-approval",
                job_id="j1",
                event_type="approval",
                payload={"approval_id": "j1:approval:1", "decision": "approve"},
                awaiting_approval=False,
            )
        )
    )
    assert wf.approval_decision is None, "premature approval must not be accepted"
    assert wf.approval_received is False
    assert wf.event_results["premature-approval"]["outcome"] == "late_approval"
    assert wf.late_events == 1

    # A genuine on-time approval is still accepted.
    _asyncio.run(
        wf.submit_event(
            models.ExternalEvent(
                event_id="on-time-approval",
                job_id="j1",
                event_type="approval",
                payload={"approval_id": "j1:approval:1", "decision": "approve"},
                awaiting_approval=True,
            )
        )
    )
    assert wf.approval_decision == "approve"
    assert wf.event_results["on-time-approval"]["outcome"] == "approved"
