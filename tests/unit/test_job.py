import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

from temporalio import workflow

from src import models
from src.models import ExternalEvent, JobState
from src.orchestration.job import ResearchJobWorkflow, _StepsExceeded


def test_max_steps_enforced():
    # Instantiate without the constructor, which touches the workflow event loop.
    wf = object.__new__(ResearchJobWorkflow)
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
    except _StepsExceeded:
        pass
    assert wf.steps_executed == 3  # refused steps never started


def test_job_snapshot_roundtrip():
    """continue_as_new (bounded job history) must preserve phase, deadline,
    approval/cancel state and completed-step results, so a job resumes WITHOUT
    re-running completed Activities."""

    wf = object.__new__(ResearchJobWorkflow)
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

    wf2 = object.__new__(ResearchJobWorkflow)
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

    wf = ResearchJobWorkflow()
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
    monkeypatch.setattr(workflow, "info", lambda: SimpleNamespace(run_id="run-1"))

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

    fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow, "now", lambda: fixed)
    wf = ResearchJobWorkflow()
    wf.spec = models.JobSpec(job_id="j1", tenant_id="u1")
    wf.report = "# Draft"
    first = wf._ensure_pending_approval()
    second = wf._ensure_pending_approval()
    assert first is second
    assert first.approval_id == "j1:approval:1"
    assert first.created_iso == fixed.isoformat()


def test_bounded_event_state():
    """MAX_EVENTS_PER_JOB caps seen_events and
    event_results so an unbounded event stream does not grow history without limit,
    while cancellation and redelivery still work past the cap."""

    wf = object.__new__(ResearchJobWorkflow)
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
        asyncio.run(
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

    # Cancellation still works after reaching the cap.
    wf.cancel_requested = False
    asyncio.run(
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
    asyncio.run(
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

    wf = object.__new__(ResearchJobWorkflow)
    wf.spec = models.JobSpec(job_id="j1", tenant_id="u1", max_loop_iterations=3)
    wf.cfg = models.WorkflowConfig()
    wf.state = models.JobState.WAITING_EVENT.value
    wf.seen_events = {}
    wf.event_results = {}
    wf.dup_events = 0
    wf.late_events = 0
    wf.cancel_requested = False
    wf.approval_decision = None
    wf.approvals = []
    wf.pending_approval = models.ApprovalRequest(
        approval_id="j1:approval:1", job_id="j1", draft_summary="draft", created_iso=""
    )
    wf._events_since_continue = 0

    # Delivered later (e.g. outbox-relayed after a crash), but stamped premature.
    asyncio.run(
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
    assert wf.approvals == []
    assert wf.event_results["premature-approval"]["outcome"] == "late_approval"
    assert wf.late_events == 1

    # A genuine on-time approval is still accepted.
    asyncio.run(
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


def test_duplicate_signal_keeps_original_confirmation():
    job = ResearchJobWorkflow()
    event = ExternalEvent("id", "job")
    asyncio.run(job.submit_event(event))
    job.state = JobState.CANCELLED
    asyncio.run(job.submit_event(event))
    assert job.dup_events == 1
    assert job.get_event_result("id")["outcome"] == "logged"
