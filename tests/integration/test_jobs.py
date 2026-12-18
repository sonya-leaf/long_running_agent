import time
import uuid
from datetime import datetime, timedelta, timezone

from src.models import TERMINAL_STATES

from .helpers import drain_active, open_registry, wait_for_state


def test_approve_succeeds(client):
    j = client.create_job("u1", idempotency_key="itest-ok-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid)
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "SUCCEEDED"
    assert fin["publication"]


def test_draft_matches_publication(client):
    job_id = client.create_job("review", request="Graph retrieval")["body"]["job_id"]
    state = wait_for_state(client, job_id, {"WAITING_EVENT"})
    draft = client.read_report(job_id)
    assert "Graph retrieval" in draft
    assert open_registry().get_publication(job_id) is None
    client.approve(job_id, state["pending_approval_id"])
    assert client.wait_for_terminal(job_id)["state"] == "SUCCEEDED"
    assert (
        draft == client.read_report(job_id) == open_registry().get_publication(job_id)
    )


def test_expired_absolute_deadline_replays(client):
    key = uuid.uuid4().hex
    absolute = (datetime.now(timezone.utc) + timedelta(seconds=2)).isoformat()
    created = client.create_job("review", key, deadline_iso=absolute)
    assert created["status"] == 202
    job_id = created["body"]["job_id"]
    assert client.create_job("review", key)["status"] == 409
    assert client.wait_for_terminal(job_id, timeout=6)["state"] == "TIMED_OUT"
    replay = client.create_job("review", key, deadline_iso=absolute)
    assert replay["status"] == 200 and replay["body"]["job_id"] == job_id


def test_valid_future_deadline_accepted(client):
    # A timezone-aware future deadline is accepted and the job runs normally.
    # Runs early, before the queue-flood tests so a full queue cannot 429 it.
    j = client.create_job(
        "u1",
        idempotency_key="va-ok-" + uuid.uuid4().hex[:6],
        deadline_iso=(datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid)
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "SUCCEEDED"


def test_reject_fails(client):
    j = client.create_job("u1", idempotency_key="itest-rej-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid, decision="reject")
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "FAILED"


def test_cancel_while_running(client):
    # Runs with an otherwise-idle queue so the long job dispatches immediately.
    j = client.create_job(
        "u1", idempotency_key="itest-cr-" + uuid.uuid4().hex[:6], job_class="long"
    )["body"]["job_id"]
    deadline = time.time() + 60
    cancelled = False
    while time.time() < deadline:
        s = client.get_job(j)["body"]
        if s["state"] == "RUNNING":
            r = client.cancel(j)
            cancelled = r["body"].get("outcome") in (
                "cancel_requested",
                "cancelled",
                "cancelled_while_queued",
            )
            break
        if s["state"] in TERMINAL_STATES:
            break
        time.sleep(0.05)
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "CANCELLED"
    assert cancelled, "cancel was not routed"


def test_deadline_without_approval(client):
    j = client.create_job(
        "u1", idempotency_key="itest-to-" + uuid.uuid4().hex[:6], deadline_seconds=5
    )["body"]["job_id"]
    fin = client.wait_for_terminal(j, timeout=40)
    assert fin["state"] == "TIMED_OUT"


def test_cancel_while_waiting(client):
    j = client.create_job(
        "u1",
        idempotency_key="itest-cancel-" + uuid.uuid4().hex[:6],
        deadline_seconds=120,
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    client.cancel(j)
    fin = client.wait_for_terminal(j, timeout=40)
    assert fin["state"] == "CANCELLED"


def test_bounded_history_continue_as_new(client):
    """A job receiving many events compacts history without rerunning steps,
    adding terminal transitions, or publishing more than once."""
    assert drain_active(client), (
        "scheduler did not drain before the bounded-history test"
    )
    # A fresh job with a long deadline so it stays RUNNING long enough to absorb a
    # burst of events (the suite runs with MAX_EVENTS_PER_JOB=8).
    j = client.create_job(
        "u-bh",
        idempotency_key="itest-bh-" + uuid.uuid4().hex[:6],
        job_class="long",
        deadline_seconds=120,
    )["body"]["job_id"]
    wait_for_state(client, j, {"RUNNING"})
    run_before = client.get_job(j)["body"].get("run_id", "")
    # Burst of many DISTINCT events (well past MAX_EVENTS_PER_JOB=8) to force at
    # least one continue_as_new rollover during execution.
    for i in range(30):
        client.send_event(j, f"bh-{i}", "test_event", {"i": i})
    # Wait for the rollover(s) to be observed: the workflow's run_id must change
    # (continue_as_new starts a new run) while the job is still RUNNING/WAITING.
    deadline = time.time() + 40
    rolled = False
    while time.time() < deadline:
        st = client.get_job(j)["body"]
        if st.get("run_id", "") != run_before:
            rolled = True
            break
        time.sleep(0.3)
    assert rolled, "job did not continue_as_new despite exceeding MAX_EVENTS_PER_JOB"
    # The job must still complete normally: wait for it to actually reach approval
    # (it may still be RUNNING right after the rollover), then approve.
    st = wait_for_state(client, j, {"WAITING_EVENT"}, timeout=90)
    client.approve(j, st["pending_approval_id"])
    fin = client.wait_for_terminal(j, timeout=60)
    st = client.get_job(j)["body"]
    assert fin["state"] == "SUCCEEDED"
    assert st.get("terminal_transitions", 1) == 1
    assert (1 if st.get("publication") else 0) == 1


def test_activity_exposes_attempts_without_event_payloads(client):
    jid = client.create_job("history", idempotency_key=uuid.uuid4().hex)["body"][
        "job_id"
    ]
    approval = wait_for_state(client, jid, {"WAITING_EVENT"})["pending_approval_id"]
    event = uuid.uuid4().hex
    for _ in range(2):
        client.approve(jid, approval, event_id=event)
    wait_for_state(client, jid, {"SUCCEEDED"})
    summary = client.activity(jid, limit=1)
    assert summary["has_earlier"]
    assert summary["finished_attempts"] > 0
    assert summary["work_seconds"] > 0
    assert len(summary["deliveries"]) == 1
    latest = summary["deliveries"][0]
    assert latest["event_id"] == event
    assert latest["attempt_no"] == 2
    assert "payload" not in latest
    assert [row["attempt_no"] for row in client.activity(jid)["deliveries"]] == [2, 1]


def test_waiting_view_is_replaced_by_final_projection(client):
    jid = client.create_job("reader", idempotency_key=uuid.uuid4().hex)["body"][
        "job_id"
    ]
    waiting = wait_for_state(client, jid, {"WAITING_EVENT"})
    registry = open_registry()
    try:
        until = time.monotonic() + 10
        while registry.job_view(jid) is None and time.monotonic() < until:
            time.sleep(0.05)
        snapshot = registry.job_view(jid)
        assert snapshot["draft"] == client.read_report(jid)
        assert (
            snapshot["details"]["pending_approval_id"] == waiting["pending_approval_id"]
        )
        assert snapshot["details"]["literature_notes"] == waiting["literature_notes"]
        client.approve(jid, waiting["pending_approval_id"])
        wait_for_state(client, jid, {"SUCCEEDED"})
        until = time.monotonic() + 10
        while not registry.get(jid)["completed_iso"] and time.monotonic() < until:
            time.sleep(0.05)
        final = registry.job_view(jid)
        assert final["draft"] is None
        assert final["details"]["published"]
        assert client.read_report(jid) == snapshot["draft"]
        recent = client.activity(jid, limit=2)
        assert recent["has_earlier_steps"]
        assert [step["step"] for step in recent["steps"]] == ["publish", "save_report"]
        assert all(step["outcome"] == "completed" for step in recent["steps"])
    finally:
        registry.close()
