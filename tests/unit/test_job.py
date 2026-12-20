import asyncio
import json
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest
from temporalio import workflow
from temporalio.exceptions import ApplicationError

from src import models
from src.models import ExternalEvent, JobState
from src.orchestration.activities import Activities
from src.orchestration.job import (
    ResearchJobWorkflow,
    _Cancelled,
    _DeadlineExceeded,
    _StepsExceeded,
)


@pytest.fixture
def scheduler_signal(monkeypatch):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    job = ResearchJobWorkflow(models.JobSpec("j", "u"))
    parent = SimpleNamespace(workflow_id="scheduler")
    handle = SimpleNamespace(signal=AsyncMock())
    sleep = AsyncMock()

    job._deadline = now + timedelta(seconds=60)
    monkeypatch.setattr(workflow, "now", lambda: now)
    monkeypatch.setattr(workflow, "info", lambda: SimpleNamespace(parent=parent))
    monkeypatch.setattr(workflow, "get_external_workflow_handle", lambda _: handle)
    monkeypatch.setattr(workflow, "patched", lambda _: True)
    monkeypatch.setattr(workflow, "logger", Mock())
    monkeypatch.setattr(asyncio, "sleep", sleep)

    return job, handle.signal, sleep


@pytest.mark.parametrize("name", ["job_waiting", "job_resumed", "job_done"])
def test_scheduler_signal_retries_with_same_job_id(scheduler_signal, name):
    job, signal, sleep = scheduler_signal

    signal.side_effect = [ApplicationError("unavailable"), None]
    asyncio.run(job._notify_parent(name))

    assert signal.await_args_list == [call(name, "j"), call(name, "j")]
    sleep.assert_awaited_once_with(1)


def test_completion_is_deferred_even_after_cancellation(scheduler_signal, monkeypatch):
    job, signal, sleep = scheduler_signal
    defer = AsyncMock()

    job.cancel_requested = True
    monkeypatch.setattr(job, "_exec", defer)
    signal.side_effect = ApplicationError("unavailable")
    asyncio.run(job._notify_parent("job_done"))

    assert signal.await_count == 3
    assert sleep.await_args_list == [call(1), call(2)]
    defer.assert_awaited_once_with(Activities.defer_completion, "j", "scheduler")


@pytest.mark.parametrize("name", ["job_waiting", "job_resumed"])
def test_unconfirmed_slot_change_stops_job(scheduler_signal, name):
    job, signal, _ = scheduler_signal

    signal.side_effect = ApplicationError("unavailable")

    with pytest.raises(RuntimeError, match=name):
        asyncio.run(job._notify_parent(name))

    assert signal.await_count == 3


@pytest.mark.parametrize("reason", [_Cancelled, _DeadlineExceeded])
def test_slot_retry_stops_at_boundary(scheduler_signal, reason):
    job, signal, sleep = scheduler_signal

    def interrupt(delay):
        if reason is _Cancelled:
            job.cancel_requested = True
        else:
            job._deadline = workflow.now()

    signal.side_effect = ApplicationError("unavailable")
    sleep.side_effect = interrupt

    with pytest.raises(reason):
        asyncio.run(job._notify_parent("job_resumed"))

    signal.assert_awaited_once()


def test_old_failed_signal_replays_without_new_timer(scheduler_signal, monkeypatch):
    job, signal, sleep = scheduler_signal

    monkeypatch.setattr(workflow, "patched", lambda _: False)
    signal.side_effect = ApplicationError("unavailable")
    asyncio.run(job._notify_parent("job_done"))

    signal.assert_awaited_once()
    sleep.assert_not_awaited()


def test_max_steps_enforced():
    wf = ResearchJobWorkflow(
        models.JobSpec("j", "u"), models.WorkflowConfig(max_steps=3)
    )

    for _ in range(3):
        wf._count_step()

    assert wf.steps_executed == 3

    with pytest.raises(_StepsExceeded):
        wf._count_step()

    assert wf.steps_executed == 3


def test_job_snapshot_roundtrip():
    wf = ResearchJobWorkflow(
        models.JobSpec("j1", "u1"), models.WorkflowConfig(max_events_per_job=7)
    )

    wf.phase = 4
    wf.literature = {"request": "topic", "queries": ["topic"]}
    wf.papers = [
        models.Paper("p", "title", "authors", "claim", paper_text="unique_pdf_excerpt")
    ]
    wf.review_search_round = 1
    wf.report = "# Report: draft"
    wf.state = JobState.WAITING_EVENT.value
    wf.approval_decision = "approve"
    wf._deadline = datetime(2026, 1, 1, tzinfo=timezone.utc)
    wf.event_results = {"e2": {"outcome": "logged"}, "e1": {"outcome": "approved"}}
    wf.dup_events = 2
    wf.late_events = 1
    wf.steps_executed = 6
    wf._events_since_continue = 9

    snap = wf._snapshot_obj()

    assert snap.phase == 4
    assert snap.report == "# Report: draft"
    assert snap.approval_decision == "approve"
    assert snap.review_search_round == 1

    encoded = json.dumps(asdict(snap), sort_keys=True)
    wf2 = ResearchJobWorkflow({**json.loads(encoded), "__job_snapshot": True})

    assert encoded.count("unique_pdf_excerpt") == 1
    assert wf2.cfg.max_events_per_job == 7
    assert wf2.papers == wf.papers
    assert wf2.spec.job_id == "j1"
    assert wf2.phase == 4
    assert wf2.literature == wf.literature
    assert wf2.report == "# Report: draft"
    assert wf2.state == models.JobState.WAITING_EVENT.value
    assert wf2.approval_decision == "approve"
    assert wf2._deadline == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert list(wf2.event_results) == ["e2", "e1"]
    assert wf2.event_results == wf.event_results
    assert wf2.steps_executed == 6
    assert wf2.review_search_round == 1
    assert wf2._events_since_continue == 0


def test_job_status_includes_identity_and_awaiting(monkeypatch):
    spec = models.JobSpec(
        "j1", "u1", job_class="long", created_iso="2026-01-01T00:00:00+00:00"
    )
    wf = ResearchJobWorkflow(spec)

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

    wf.approval_decision = "approve"

    assert wf.get_status().awaiting_approval is False


def test_pending_approval_correlation_is_stable(monkeypatch):
    fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)

    monkeypatch.setattr(workflow, "now", lambda: fixed)

    wf = ResearchJobWorkflow(models.JobSpec("j1", "u1"))

    wf.report = "# Draft"
    first = wf._ensure_pending_approval()
    second = wf._ensure_pending_approval()

    assert first is second
    assert first.approval_id == "j1:approval:1"
    assert first.created_iso == fixed.isoformat()


def test_bounded_event_state():
    wf = ResearchJobWorkflow(
        models.JobSpec("j", "u"), models.WorkflowConfig(max_events_per_job=3)
    )

    for i in range(10):
        asyncio.run(
            wf.submit_event(
                models.ExternalEvent(
                    event_id=f"e{i}", job_id="j", event_type="test_event", payload={}
                )
            )
        )

    assert list(wf.event_results) == ["e7", "e8", "e9"]

    asyncio.run(
        wf.submit_event(
            models.ExternalEvent(
                event_id="cancel-x", job_id="j", event_type="cancel", payload={}
            )
        )
    )

    assert wf.cancel_requested is True
    assert len(wf.event_results) <= 3

    wf.dup_events = 0
    asyncio.run(
        wf.submit_event(
            models.ExternalEvent(
                event_id="e9", job_id="j", event_type="test_event", payload={}
            )
        )
    )

    assert wf.dup_events == 1
    assert len(wf.event_results) <= 3


def test_premature_approval_stays_inert_when_delivered_later():
    wf = ResearchJobWorkflow(models.JobSpec("j1", "u1"))

    wf.state = JobState.WAITING_EVENT.value
    wf.pending_approval = models.ApprovalRequest(
        approval_id="j1:approval:1", job_id="j1", draft_summary="draft", created_iso=""
    )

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
    job = ResearchJobWorkflow(models.JobSpec("job", "u"))
    event = ExternalEvent("id", "job")

    asyncio.run(job.submit_event(event))
    job.state = JobState.CANCELLED
    asyncio.run(job.submit_event(event))

    assert job.dup_events == 1
    assert job.get_event_result("id")["outcome"] == "logged"


def test_signals_before_run_use_restored_approval_and_respect_cancellation():
    previous = ResearchJobWorkflow(models.JobSpec("j", "u"))

    previous.state = JobState.WAITING_EVENT.value
    previous.pending_approval = models.ApprovalRequest("a", "j", "draft", "")
    snapshot = {**asdict(previous._snapshot_obj()), "__job_snapshot": True}
    approval = ExternalEvent(
        "approve", "j", "approval", {"approval_id": "a", "decision": "approve"}
    )
    job = ResearchJobWorkflow(snapshot)

    asyncio.run(job.submit_event(approval))

    assert job.approval_decision == "approve"

    cancelled = ResearchJobWorkflow(snapshot)

    asyncio.run(cancelled.submit_event(ExternalEvent("stop", "j", "cancel")))
    asyncio.run(cancelled.submit_event(approval))

    assert cancelled.cancel_requested
    assert cancelled.approvals == []
    assert cancelled.get_event_result("approve")["outcome"] == "late_approval"


def test_misrouted_signals_cannot_change_job():
    job = ResearchJobWorkflow(models.JobSpec("j", "u"))

    asyncio.run(job.submit_event(ExternalEvent("stop", "other", "cancel")))
    asyncio.run(job.slot_granted("other"))

    assert not job.cancel_requested
    assert not job.resume_granted
    assert job.get_event_result("stop") is None
