import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import ValidationError

from src.api.schemas import CreateJobRequest, EventRequest
from src.api.server import _await_admission, _merge_status


@pytest.mark.parametrize(
    ("projected", "decision"),
    [("RUNNING", "admitted"), ("WAITING_EVENT", "admitted"), ("REJECTED", "rejected")],
)
def test_admission_during_scheduler_query_outage(projected, decision):
    scheduler = AsyncMock()

    scheduler.get_admission.side_effect = ["pending", "pending"]
    registry = Mock()

    registry.get.side_effect = [{"status": "QUEUED"}, {"status": projected}]

    assert asyncio.run(_await_admission(scheduler, registry, "job")) == decision
    assert scheduler.get_admission.await_count == 2


def test_swagger_request_examples_match_readme():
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


def test_api_status_merges_registry_timestamps():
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


@pytest.mark.parametrize("event_id", ["", " ", "x" * 201])
def test_event_requires_a_bounded_identity(event_id):
    with pytest.raises(ValidationError):
        EventRequest(event_id=event_id, event_type="cancel")


def test_conflicting_deadlines_rejected():
    with pytest.raises(ValidationError):
        CreateJobRequest(
            tenant_id="x", deadline_iso="2035-01-01T00:00:00Z", deadline_seconds=10
        )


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
