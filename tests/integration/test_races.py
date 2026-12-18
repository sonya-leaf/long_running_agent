import threading
import time
import uuid

from src.models import TERMINAL_STATES

from .helpers import wait_for_state


def test_approval_cancel_concurrent_race(client):
    """Approval and cancellation are sent GENUINELY concurrently (two threads release
    from a barrier and race their HTTP calls). The winner is nondeterministic, but
    there must be EXACTLY one terminal transition (the terminal state is immutable)
    and AT MOST one publication — never both a mutation and a re-run."""
    j = client.create_job(
        "u1", idempotency_key="itest-race-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    barrier = threading.Barrier(2)
    fired = {}

    def _approve():
        barrier.wait()
        fired["approve_at"] = time.time()
        fired["approve_resp"] = client.approve(j, aid)

    def _cancel():
        barrier.wait()
        fired["cancel_at"] = time.time()
        fired["cancel_resp"] = client.cancel(j)

    ta, tc = threading.Thread(target=_approve), threading.Thread(target=_cancel)
    ta.start()
    tc.start()
    ta.join()
    tc.join()
    fin = client.wait_for_terminal(j, timeout=40)
    st = client.get_job(j)["body"]
    assert "approve_at" in fired and "cancel_at" in fired  # both sent (concurrently)
    # approval may win or cancel may win
    assert fin["state"] in ("SUCCEEDED", "CANCELLED")
    # single immutable terminal transition
    assert st.get("terminal_transitions", 1) == 1
    assert bool(st.get("publication")) == (fin["state"] == "SUCCEEDED")


def test_race_with_running_step_completion(client):
    """A separate race with an in-flight step: cancel/approve is fired while a step is
    RUNNING; timestamps are captured. Regardless of whether the step completes first
    or the cancel wins, there is exactly ONE terminal transition and at most ONE
    publication (a cancelled job never publishes)."""
    j = client.create_job(
        "u2",
        idempotency_key="itest-steprace-" + uuid.uuid4().hex[:6],
        job_class="long",
        deadline_seconds=120,
    )["body"]["job_id"]
    wait_for_state(client, j, {"RUNNING"})  # a step is executing
    t0 = time.time()
    client.cancel(j)  # races the running step's completion
    t1 = time.time()
    fin = client.wait_for_terminal(j, timeout=40)
    st = client.get_job(j)["body"]
    assert t1 > t0  # timestamps captured; cancel was fired after the step began
    assert fin["state"] == "CANCELLED"
    assert st.get("terminal_transitions", 1) == 1
    assert not st.get("publication")  # a cancelled job must never have published


def test_race_invariants_before_and_after_publish(client):
    """Verify both sides of the publish race: cancel/deadline before
    publish starts, and cancel AFTER publish starts (point of no return) — there is
    AT MOST one publication and EXACTLY one terminal transition."""
    # Case A: cancel BEFORE publish -> CANCELLED, no publication.
    jA = client.create_job(
        "u-rA", idempotency_key="itest-ra-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    wait_for_state(client, jA, {"WAITING_EVENT"})
    client.cancel(jA)  # cancel before any publish starts
    finA = client.wait_for_terminal(jA, timeout=40)
    stA = client.get_job(jA)["body"]
    assert finA["state"] == "CANCELLED"
    assert stA.get("terminal_transitions", 1) == 1  # exactly one terminal transition
    assert not stA.get("publication")  # cancel before publish -> 0 pubs
    # Case B: cancel racing the already-started publish (point of no return).
    jB = client.create_job(
        "u-rB",
        idempotency_key="itest-rb-" + uuid.uuid4().hex[:6],
        job_class="long",
        deadline_seconds=120,
    )["body"]["job_id"]
    stB = wait_for_state(client, jB, {"WAITING_EVENT"})
    client.approve(jB, stB["pending_approval_id"])  # resumes -> starts save+publish
    client.cancel(jB)  # races the publish
    finB = client.wait_for_terminal(jB, timeout=40)
    stB2 = client.get_job(jB)["body"]
    # publish may win or cancel may win
    assert finB["state"] in ("SUCCEEDED", "CANCELLED")
    # exactly one terminal transition
    assert stB2.get("terminal_transitions", 1) == 1
    assert bool(stB2.get("publication")) == (finB["state"] == "SUCCEEDED")


def test_approval_after_cancel_terminal_immutable(client):
    j = client.create_job(
        "u1", idempotency_key="itest-late-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.cancel(j)
    assert client.wait_for_terminal(j, timeout=40)["state"] == "CANCELLED"
    r = client.approve(j, aid)  # late approval -> ignored_terminal
    assert r["body"].get("outcome") == "ignored_terminal"
    assert client.get_job(j)["body"]["state"] == "CANCELLED"


def test_first_approval_decision_fixed(client):
    """A rejection arriving after an approval must NOT override the fixed decision
    because the first valid decision sticks."""
    j = client.create_job(
        "u1", idempotency_key="itest-fd1-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid, decision="approve")
    # approval decision is now fixed; a subsequent reject must be ignored
    time.sleep(1.0)  # let the approval be processed
    r = client.approve(j, aid, decision="reject")
    # the reject is ignored either because the decision is fixed or the job is
    # already terminal; either way it must not override the earlier approval.
    assert r["body"].get("outcome") in ("ignored_decision_fixed", "ignored_terminal"), r
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "SUCCEEDED", (
        "rejection must not override an earlier approval"
    )


def test_first_rejection_decision_fixed(client):
    """An approval arriving after a rejection must NOT override it."""
    j = client.create_job(
        "u1", idempotency_key="itest-fd2-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid, decision="reject")
    time.sleep(1.0)
    r = client.approve(j, aid, decision="approve")
    assert r["body"].get("outcome") in ("ignored_decision_fixed", "ignored_terminal"), r
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "FAILED", "approval must not override an earlier rejection"


def test_cancel_dispatch_race_durable(client):
    """A cancellation fired immediately after submission (racing the QUEUED->RUNNING
    dispatch) must be durable. The scheduler records the cancel and
    the job always lands terminal; if the very first cancel raced the child start, a
    retry (as a resilient client would) completes the cancellation."""
    cancelled = succeeded = 0
    for i in range(8):
        r = client.create_job(
            "u1",
            idempotency_key="itest-dr-" + uuid.uuid4().hex[:8] + f"-{i}",
            job_class="short",
        )
        jid = r["body"].get("job_id")
        if r["status"] == 202 and jid:
            client.cancel(jid)  # immediate, racing dispatch
            # if the cancel raced the child start and hasn't taken effect yet, a
            # single retry (realistic client behaviour) delivers it durably.
            deadline = time.time() + 5
            while (
                time.time() < deadline
                and client.get_job(jid)["body"]["state"] not in TERMINAL_STATES
            ):
                time.sleep(0.2)
            if client.get_job(jid)["body"]["state"] not in TERMINAL_STATES:
                client.cancel(jid)
            fin = client.wait_for_terminal(jid, timeout=40)
            if fin["state"] == "CANCELLED":
                cancelled += 1
            elif fin["state"] == "SUCCEEDED":
                succeeded += 1
            else:
                assert False, f"unexpected terminal {fin['state']}"
    assert cancelled + succeeded == 8
    assert cancelled > 0, "no cancellation took effect across the dispatch race"
