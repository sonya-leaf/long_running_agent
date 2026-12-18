import time
import uuid

from .helpers import drain_active, wait_for_state


def test_cancel_publish_race_point_of_no_return(client):
    """A job that published must end SUCCEEDED; a job
    that ends CANCELLED must never have published. Approve+cancel race -> assert the
    invariant both ways, across several attempts."""
    assert drain_active(client), (
        "scheduler did not drain before the publish/cancel race test"
    )
    outcomes = set()
    for _ in range(4):
        j = client.create_job(
            "u1", idempotency_key="itest-pon-" + uuid.uuid4().hex[:8]
        )["body"]["job_id"]
        wait_for_state(client, j, {"WAITING_EVENT"})
        aid = client.get_job(j)["body"]["pending_approval_id"]
        client.approve(j, aid)  # starts save+publish
        client.cancel(j)  # races the publish
        fin = client.wait_for_terminal(j, timeout=40)
        pubs = 1 if fin.get("publication") else 0
        outcomes.add(fin["state"])
        if fin["state"] == "CANCELLED":
            assert pubs == 0, f"CANCELLED job published: {fin}"
        elif fin["state"] == "SUCCEEDED":
            assert pubs == 1, f"SUCCEEDED job did not publish once: {fin}"
        # Never a CANCELLED job holding a committed publication.
        assert not (fin["state"] == "CANCELLED" and pubs > 0)
    assert outcomes, "no terminal outcome observed"


def test_cancel_after_publish_is_ignored(client):
    """Once the publication side effect has committed
    (published=True), a cancel must not turn the outcome into CANCELLED."""
    assert drain_active(client), "scheduler did not drain before the publish-after test"
    j = client.create_job("u1", idempotency_key="itest-ap-" + uuid.uuid4().hex[:8])[
        "body"
    ]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid)
    dl = time.time() + 40
    while time.time() < dl:
        s = client.get_job(j)["body"]
        if s.get("published") or s["state"] == "SUCCEEDED":
            break
        time.sleep(0.1)
    r = client.cancel(j)  # late cancel after the publish point of no return
    assert r["body"].get("outcome") == "ignored_terminal", r
    fin = client.wait_for_terminal(j, timeout=40)
    assert fin["state"] == "SUCCEEDED", fin
    assert fin.get("published") is True and fin.get("publication")


def test_duplicate_cancel(client):
    """A cancel returns the workflow's actual outcome: the first cancel is
    cancel_requested (or cancelled_while_queued), the job is cancelled exactly once
    with no publication, and any later cancel (same or fresh event_id) to the now
    terminal job is ignored_terminal — never blindly replaced with 'cancelled'."""
    assert drain_active(client), (
        "scheduler did not drain before the duplicate-cancel test"
    )
    j = client.create_job("u1", idempotency_key="itest-dc-" + uuid.uuid4().hex[:8])[
        "body"
    ]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    r1 = client.send_event(j, "cancel-dup-1", "cancel", {})
    assert r1["body"].get("outcome") in (
        "cancel_requested",
        "cancelled_while_queued",
    ), r1
    fin = client.wait_for_terminal(j, timeout=40)
    assert fin["state"] == "CANCELLED"
    assert not fin.get("publication")
    # Same event_id again (a confirmed redelivery, deduplicated at the API) and a
    # fresh cancel (new event -> ignored_terminal). Neither may be blindly
    # replaced with 'cancelled', and the terminal state must stay unchanged.
    for evid in ("cancel-dup-1", "cancel-fresh-2"):
        r = client.send_event(j, evid, "cancel", {})
        expected = "deduplicated" if evid == "cancel-dup-1" else "ignored_terminal"
        assert r["body"].get("outcome") == expected, (evid, r)
        assert client.get_job(j)["body"]["state"] == "CANCELLED"  # terminal unchanged


def test_terminal_state_immutable_no_mutation(client):
    """After a terminal state, every late event is ignored_terminal; the state never
    changes and terminal_transitions stays exactly 1."""
    assert drain_active(client), (
        "scheduler did not drain before the terminal-immutability test"
    )
    j = client.create_job("u1", idempotency_key="itest-ti-" + uuid.uuid4().hex[:8])[
        "body"
    ]["job_id"]
    wait_for_state(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid)
    fin = client.wait_for_terminal(j, timeout=40)
    assert fin["state"] == "SUCCEEDED"
    state = fin["state"]
    for evid, etype, payload in (
        ("late-approve", "approval", {"approval_id": aid, "decision": "approve"}),
        ("late-cancel", "cancel", {}),
    ):
        r = client.send_event(j, evid, etype, payload)
        assert r["body"].get("outcome") == "ignored_terminal", (evid, r)
        assert client.get_job(j)["body"]["state"] == state  # unchanged
    st = client.get_job(j)["body"]
    assert st.get("terminal_transitions", 1) == 1  # no terminal mutation
    assert st.get("published") is True
