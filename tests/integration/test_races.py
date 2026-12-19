import threading
import time
import uuid

from src.models import TERMINAL_STATES

from .helpers import wait_for_state


def test_approval_cancel_concurrent_race(client):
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

    assert "approve_at" in fired and "cancel_at" in fired
    assert fin["state"] in ("SUCCEEDED", "CANCELLED")
    assert st.get("terminal_transitions", 1) == 1
    assert bool(st.get("publication")) == (fin["state"] == "SUCCEEDED")


def test_race_with_running_step_completion(client):
    j = client.create_job(
        "u2",
        idempotency_key="itest-steprace-" + uuid.uuid4().hex[:6],
        job_class="long",
        deadline_seconds=120,
    )["body"]["job_id"]

    wait_for_state(client, j, {"RUNNING"})

    t0 = time.time()

    client.cancel(j)

    t1 = time.time()
    fin = client.wait_for_terminal(j, timeout=40)
    st = client.get_job(j)["body"]

    assert t1 > t0
    assert fin["state"] == "CANCELLED"
    assert st.get("terminal_transitions", 1) == 1
    assert not st.get("publication")


def test_race_invariants_before_and_after_publish(client):
    jA = client.create_job(
        "u-rA", idempotency_key="itest-ra-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]

    wait_for_state(client, jA, {"WAITING_EVENT"})
    client.cancel(jA)

    finA = client.wait_for_terminal(jA, timeout=40)
    stA = client.get_job(jA)["body"]

    assert finA["state"] == "CANCELLED"
    assert stA.get("terminal_transitions", 1) == 1
    assert not stA.get("publication")

    jB = client.create_job(
        "u-rB",
        idempotency_key="itest-rb-" + uuid.uuid4().hex[:6],
        job_class="long",
        deadline_seconds=120,
    )["body"]["job_id"]

    stB = wait_for_state(client, jB, {"WAITING_EVENT"})

    client.approve(jB, stB["pending_approval_id"])
    client.cancel(jB)

    finB = client.wait_for_terminal(jB, timeout=40)
    stB2 = client.get_job(jB)["body"]

    assert finB["state"] in ("SUCCEEDED", "CANCELLED")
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

    r = client.approve(j, aid)

    assert r["body"].get("outcome") == "ignored_terminal"
    assert client.get_job(j)["body"]["state"] == "CANCELLED"


def test_first_approval_decision_fixed(client):
    j = client.create_job(
        "u1", idempotency_key="itest-fd1-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]

    wait_for_state(client, j, {"WAITING_EVENT"})

    aid = client.get_job(j)["body"]["pending_approval_id"]

    client.approve(j, aid, decision="approve")
    time.sleep(1.0)

    r = client.approve(j, aid, decision="reject")

    assert r["body"].get("outcome") in ("ignored_decision_fixed", "ignored_terminal"), r

    fin = client.wait_for_terminal(j, timeout=60)

    assert fin["state"] == "SUCCEEDED", (
        "rejection must not override an earlier approval"
    )


def test_first_rejection_decision_fixed(client):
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
    cancelled = succeeded = 0

    for i in range(8):
        r = client.create_job(
            "u1",
            idempotency_key="itest-dr-" + uuid.uuid4().hex[:8] + f"-{i}",
            job_class="short",
        )

        jid = r["body"].get("job_id")

        if r["status"] == 202 and jid:
            client.cancel(jid)

            # The first cancel may race child startup.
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
