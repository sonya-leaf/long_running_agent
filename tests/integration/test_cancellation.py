import time
import uuid

from .helpers import drain_active, wait_for_state


def test_cancel_publish_race_point_of_no_return(client):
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

        client.approve(j, aid)
        client.cancel(j)

        fin = client.wait_for_terminal(j, timeout=40)

        pubs = 1 if fin.get("publication") else 0

        outcomes.add(fin["state"])

        if fin["state"] == "CANCELLED":
            assert pubs == 0, f"CANCELLED job published: {fin}"
        elif fin["state"] == "SUCCEEDED":
            assert pubs == 1, f"SUCCEEDED job did not publish once: {fin}"

        assert not (fin["state"] == "CANCELLED" and pubs > 0)

    assert outcomes, "no terminal outcome observed"


def test_cancel_after_publish_is_ignored(client):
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

    r = client.cancel(j)

    assert r["body"].get("outcome") == "ignored_terminal", r

    fin = client.wait_for_terminal(j, timeout=40)

    assert fin["state"] == "SUCCEEDED", fin
    assert fin.get("published") is True and fin.get("publication")


def test_duplicate_cancel(client):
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

    for evid in ("cancel-dup-1", "cancel-fresh-2"):
        r = client.send_event(j, evid, "cancel", {})
        expected = "deduplicated" if evid == "cancel-dup-1" else "ignored_terminal"

        assert r["body"].get("outcome") == expected, (evid, r)
        assert client.get_job(j)["body"]["state"] == "CANCELLED"


def test_terminal_state_immutable_no_mutation(client):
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
        assert client.get_job(j)["body"]["state"] == state

    st = client.get_job(j)["body"]

    assert st.get("terminal_transitions", 1) == 1
    assert st.get("published") is True
