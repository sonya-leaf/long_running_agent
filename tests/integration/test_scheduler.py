import time
import uuid

from src.models import TERMINAL_STATES

from .helpers import drain_active, fill_slots


def test_scheduler_multiple_rollovers(client):
    assert drain_active(client), "scheduler did not drain before the rollover test"

    def drain_and_roll():
        dl = time.time() + 180

        while time.time() < dl:
            for jid in _active:
                s = client.get_job(jid)["body"]

                if s["state"] == "WAITING_EVENT" and s.get("pending_approval_id"):
                    client.approve(jid, s["pending_approval_id"])

            if all(
                client.get_job(j)["body"]["state"] in TERMINAL_STATES for j in _active
            ):
                return

            time.sleep(0.5)

    before = client.load().get("rollover_count", 0)

    for batch in range(2):
        _active = []

        for i in range(50):
            r = client.create_job(
                "u1",
                idempotency_key=f"itest-ro-{batch}-{uuid.uuid4().hex[:6]}-{i}",
                job_class="short",
            )

            if r["status"] == 202 and r["body"].get("job_id"):
                _active.append(r["body"]["job_id"])

        drain_and_roll()

    after = client.load().get("rollover_count", 0)

    assert after - before >= 2, (
        f"expected >=2 continue_as_new rollovers, got {after - before}"
    )


def test_fairness_no_starvation(client):
    users = ["alice", "bob", "carol"]
    ids = []

    for u in users:
        for i in range(4):
            r = client.create_job(
                u,
                idempotency_key=f"itest-fair-{u}-{uuid.uuid4().hex[:6]}-{i}",
                job_class="short",
            )

            if r["status"] == 202 and r["body"].get("job_id"):
                ids.append(r["body"]["job_id"])

    assert len(ids) >= 9, f"too few fairness jobs admitted: {len(ids)}"

    deadline = time.time() + 180
    approved = set()

    while time.time() < deadline:
        states = {}

        for jid in ids:
            s = client.get_job(jid)["body"]

            states[jid] = s["state"]

            if (
                s["state"] == "WAITING_EVENT"
                and jid not in approved
                and s.get("pending_approval_id")
            ):
                client.approve(jid, s["pending_approval_id"])
                approved.add(jid)

        if all(states[j] in TERMINAL_STATES for j in ids):
            break

        time.sleep(0.5)

    assert all(states[j] in TERMINAL_STATES for j in ids), f"jobs starved: {states}"


def test_concurrency_limit_respected(client):
    mc = client.load().get("max_concurrency")
    mpu = client.load().get("max_per_user")

    assert mc and mc > 0

    ids = [
        client.create_job(
            "u1",
            idempotency_key="itest-conc-" + uuid.uuid4().hex[:6],
            job_class="short",
        )["body"]["job_id"]
        for _ in range(20)
    ]
    deadline = time.time() + 120

    while time.time() < deadline:
        for jid in list(ids):
            s = client.get_job(jid)["body"]

            if s["state"] == "WAITING_EVENT" and s.get("pending_approval_id"):
                client.approve(jid, s["pending_approval_id"])

        snap = client.load()

        assert snap["running_total"] <= mc, "global concurrency limit exceeded"

        for u, n in (snap.get("running_per_user") or {}).items():
            assert n <= mpu, f"per-user concurrency limit exceeded for {u}"

        if client.get_job(ids[-1])["body"]["state"] in TERMINAL_STATES:
            break

        time.sleep(0.2)
    else:
        raise TimeoutError("jobs did not drain")


def wait_queued(client, jid, timeout=40):
    dl = time.time() + timeout

    while time.time() < dl:
        s = client.get_job(jid)["body"]

        if s["state"] == "QUEUED":
            return s

        if s["state"] in TERMINAL_STATES:
            return s

        time.sleep(0.05)

    raise TimeoutError(f"{jid} never observed queued")


def test_approval_to_queued_job_invalid(client):
    mc = client.load().get("max_concurrency")

    fill_slots(client, mc)

    j = client.create_job("u1", idempotency_key="itest-queued-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]

    s = wait_queued(client, j)

    assert s["state"] == "QUEUED"

    sent = client.approve(j, f"{j}:approval:1")

    assert sent["status"] == 409, sent
    assert sent["body"]["outcome"] == "invalid_state"


def test_deadline_in_queue(client):
    mc = client.load().get("max_concurrency")

    fill_slots(client, mc)

    j = client.create_job(
        "u1",
        idempotency_key="itest-dq-" + uuid.uuid4().hex[:6],
        job_class="short",
        deadline_seconds=3,
    )["body"]["job_id"]

    fin = client.wait_for_terminal(j, timeout=5)

    assert fin["state"] == "TIMED_OUT"
    assert not fin["started_iso"]
    assert fin["error"] == "deadline exceeded in queue"


def test_cancel_while_queued(client):
    mc = client.load().get("max_concurrency")

    fill_slots(client, mc)

    j = client.create_job("u1", idempotency_key="itest-cq-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]

    s = wait_queued(client, j)

    assert s["state"] == "QUEUED"

    r = client.cancel(j)

    assert r["body"].get("outcome") in (
        "cancelled_while_queued",
        "cancelled",
        "cancel_requested",
    )

    fin = client.wait_for_terminal(j, timeout=40)

    assert fin["state"] == "CANCELLED"


def test_many_concurrent_waiting_and_expiry(client):
    jobs = []

    for i in range(12):
        jobs.append(
            client.create_job(
                "u1",
                idempotency_key="itest-cw-" + uuid.uuid4().hex[:6],
                job_class="short",
            )["body"]["job_id"]
        )

    for i in range(4):
        jobs.append(
            client.create_job(
                "u1",
                idempotency_key="itest-ce-" + uuid.uuid4().hex[:6],
                job_class="short",
                deadline_seconds=2,
            )["body"]["job_id"]
        )

    deadline_t = time.time() + 60

    while time.time() < deadline_t:
        states = {}

        for jid in jobs:
            s = client.get_job(jid)["body"]

            states[jid] = s["state"]

        pending = [j for j, s in states.items() if s in ("QUEUED", "RUNNING")]

        if not pending:
            break

        time.sleep(0.4)

    for jid in jobs:
        s = client.get_job(jid)["body"]

        if s["state"] == "WAITING_EVENT" and s.get("pending_approval_id"):
            client.approve(jid, s["pending_approval_id"])

    fin = {}

    for jid in jobs:
        fin[jid] = client.wait_for_terminal(jid, timeout=60)["state"]

    allowed = {"SUCCEEDED", "TIMED_OUT"}

    assert all(f in allowed for f in fin.values()), f"unexpected terminal states: {fin}"
    assert sum(1 for f in fin.values() if f == "SUCCEEDED") >= 8
    assert sum(1 for f in fin.values() if f == "TIMED_OUT") >= 1
