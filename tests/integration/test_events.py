import threading
import uuid
from contextlib import closing

from src import runner

from .helpers import open_registry, wait_for_state


def test_duplicate_approval_event_single_publication(client):
    j = client.create_job("u1", idempotency_key="itest-dup-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]

    wait_for_state(client, j, {"WAITING_EVENT"})

    aid = client.get_job(j)["body"]["pending_approval_id"]
    eid = "itest-dup-event"

    r1 = client.approve(j, aid, event_id=eid)

    assert r1["body"].get("outcome") == "approved", r1

    r2 = client.approve(j, aid, event_id=eid)

    assert r2["body"].get("outcome") == "deduplicated", r2

    fin = client.wait_for_terminal(j, timeout=60)

    assert fin["state"] == "SUCCEEDED"
    assert runner.wait_for_workflow_result(j) == "SUCCEEDED"
    assert fin["terminal_transitions"] == 1

    with closing(open_registry()) as registry:
        assert registry.get_publication(j) == client.read_report(j)

    reg = open_registry()

    ev = [e for e in reg.get_events(j) if e["event_id"] == eid]

    assert len(ev) == 1, "dedup table must have exactly one row for the event_id"
    assert ev[0]["delivery_count"] == 2, "dedup delivery_count must equal delivery rows"

    rows = [r for r in reg.get_event_deliveries(j) if r["event_id"] == eid]

    assert len(rows) == 2, (
        "delivery log must record both deliveries (redelivery counted)"
    )

    reg.close()


def test_approval_after_timeout_cannot_publish(client):
    response = client.create_job(
        "deadline", idempotency_key=uuid.uuid4().hex, deadline_seconds=10
    )

    job = response["body"]["job_id"]

    waiting = wait_for_state(client, job, {"WAITING_EVENT"})

    assert client.wait_for_terminal(job, timeout=20)["state"] == "TIMED_OUT"

    late = client.approve(job, waiting["pending_approval_id"])

    assert late["body"]["outcome"] == "ignored_terminal"

    final = client.get_job(job)["body"]

    assert final["state"] == "TIMED_OUT"
    assert final["terminal_transitions"] == 1
    assert runner.wait_for_workflow_result(job) == "TIMED_OUT"

    with closing(open_registry()) as registry:
        assert registry.get_publication(job) is None


def test_event_cross_job_conflict_409(client):
    eid = "xjob-" + uuid.uuid4().hex[:8]
    j1 = client.create_job(
        "u1", idempotency_key="itest-xj1-" + uuid.uuid4().hex[:6], job_class="short"
    )["body"]["job_id"]

    wait_for_state(client, j1, {"WAITING_EVENT"})

    aid1 = client.get_job(j1)["body"]["pending_approval_id"]

    r1 = client.approve(j1, aid1, event_id=eid)

    assert r1["status"] in (200, 202), r1
    assert client.wait_for_terminal(j1, timeout=60)["state"] == "SUCCEEDED"

    j2 = client.create_job(
        "u1", idempotency_key="itest-xj2-" + uuid.uuid4().hex[:6], job_class="short"
    )["body"]["job_id"]

    wait_for_state(client, j2, {"WAITING_EVENT"})

    aid2 = client.get_job(j2)["body"]["pending_approval_id"]

    r2 = client.approve(j2, aid2, event_id=eid)

    assert r2["status"] == 409, r2
    assert r2["body"].get("outcome") == "conflict_cross_job"

    r3 = client.approve(j2, aid2, event_id="xjob-fresh-" + uuid.uuid4().hex[:8])

    assert r3["status"] in (200, 202), r3
    assert client.wait_for_terminal(j2, timeout=60)["state"] == "SUCCEEDED"


def test_event_redelivery_after_failure_consistent(client):
    j = client.create_job(
        "u1",
        idempotency_key="itest-redel-" + uuid.uuid4().hex[:6],
        job_class="short",
        deadline_seconds=120,
    )["body"]["job_id"]

    wait_for_state(client, j, {"WAITING_EVENT"})

    aid = client.get_job(j)["body"]["pending_approval_id"]
    eid = "redel-" + uuid.uuid4().hex[:8]

    r1 = client.approve(j, aid, event_id=eid)

    assert r1["status"] in (200, 202), r1
    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"

    r2 = client.approve(j, aid, event_id=eid)

    assert r2["body"].get("outcome") == "deduplicated", r2

    reg = open_registry()

    ev = [e for e in reg.get_events(j) if e["event_id"] == eid]

    assert len(ev) == 1, "dedup table must have exactly one row for the event_id"
    assert ev[0]["delivery_count"] == 2, "dedup delivery_count must equal delivery rows"

    rows = [r for r in reg.get_event_deliveries(j) if r["event_id"] == eid]

    assert len(rows) == 2, (
        "delivery log must record both deliveries (redelivery counted)"
    )


def test_durable_dedup_confirmed_redelivery(client):
    j = client.create_job(
        "u-dd", idempotency_key="itest-dd-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]

    wait_for_state(client, j, {"WAITING_EVENT"})

    eid = "dd-" + uuid.uuid4().hex[:6]

    r1 = client.send_event(j, eid, "test_event", {"x": 1})

    assert r1["body"]["outcome"] == "logged", r1

    r2 = client.send_event(j, eid, "test_event", {"x": 1})

    assert r2["body"]["outcome"] == "deduplicated", r2
    assert client.get_job(j)["body"]["state"] == "WAITING_EVENT"

    reg = open_registry()

    rows = [r for r in reg.get_event_deliveries(j) if r["event_id"] == eid]

    assert [r["outcome"] for r in rows] == ["logged", "deduplicated"]


def test_premature_approval_not_valid_on_redelivery(client):
    j = client.create_job(
        "u-pre",
        idempotency_key="itest-pre-" + uuid.uuid4().hex[:6],
        job_class="long",
        deadline_seconds=120,
    )["body"]["job_id"]

    wait_for_state(client, j, {"RUNNING"})

    eid = "pre-" + uuid.uuid4().hex[:6]

    r1 = client.approve(j, f"{j}:approval:1", event_id=eid)

    assert r1["body"]["outcome"] == "late_approval", r1

    st = wait_for_state(client, j, {"WAITING_EVENT"}, timeout=90)

    r2 = client.approve(j, st["pending_approval_id"], event_id=eid)

    assert r2["body"]["outcome"] == "deduplicated", r2
    assert client.get_job(j)["body"]["state"] == "WAITING_EVENT"


def test_concurrent_identical_event_single_job(client):
    j = client.create_job(
        "u-ce", idempotency_key="itest-ce-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]

    wait_for_state(client, j, {"WAITING_EVENT"})

    aid = client.get_job(j)["body"]["pending_approval_id"]
    eid = "ce-" + uuid.uuid4().hex[:8]
    results = []

    def post():
        results.append(client.approve(j, aid, event_id=eid))

    threads = [threading.Thread(target=post) for _ in range(8)]

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    outcomes = [r["body"]["outcome"] for r in results]

    assert all(o in ("approved", "deduplicated") for o in outcomes), outcomes
    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"

    reg = open_registry()

    ev = [e for e in reg.get_events(j) if e["event_id"] == eid]

    assert len(ev) == 1, "exactly one canonical dedup row"
    assert ev[0]["delivery_count"] == len(results), "delivery_count == deliveries"

    rows = [r for r in reg.get_event_deliveries(j) if r["event_id"] == eid]

    assert len(rows) == len(results)


def test_concurrent_same_event_id_cross_job(client):
    eid = "cj-" + uuid.uuid4().hex[:8]
    jobs = []

    for i in range(3):
        j = client.create_job(
            f"u-cj{i}",
            idempotency_key=f"itest-cj{i}-" + uuid.uuid4().hex[:6],
            deadline_seconds=120,
        )["body"]["job_id"]

        wait_for_state(client, j, {"WAITING_EVENT"})
        jobs.append((j, client.get_job(j)["body"]["pending_approval_id"]))

    results = {}

    def post(idx, j, aid):
        results[idx] = client.approve(j, aid, event_id=eid)

    threads = [
        threading.Thread(target=post, args=(i, j, aid))
        for i, (j, aid) in enumerate(jobs)
    ]

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    winners = [r for r in results.values() if r["status"] in (200, 202)]
    losers = [r for r in results.values() if r["status"] == 409]

    assert len(winners) == 1, results
    assert len(losers) == 2
    assert all(r["body"].get("outcome") == "conflict_cross_job" for r in losers)

    for i, r in results.items():
        if r["status"] == 409:
            j, aid = jobs[i]

            fresh = client.approve(j, aid, event_id="cj-fresh-" + uuid.uuid4().hex[:8])

            assert fresh["status"] in (200, 202)
            assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"

    reg = open_registry()

    shared_rows = [x for x in reg.get_event_deliveries() if x["event_id"] == eid]

    assert len(shared_rows) == 1, "only the winner registered the shared event_id"


def test_concurrent_same_event_id_different_payload(client):
    j = client.create_job(
        "u-cp", idempotency_key="itest-cp-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]

    wait_for_state(client, j, {"WAITING_EVENT"})

    eid = "cp-" + uuid.uuid4().hex[:8]
    results = {}

    def post(idx, payload):
        results[idx] = client.send_event(j, eid, "test_event", payload)

    threads = [threading.Thread(target=post, args=(i, {"x": i})) for i in range(6)]

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    winners = [r for r in results.values() if r["status"] in (200, 202)]
    losers = [r for r in results.values() if r["status"] == 409]

    assert len(winners) == 1, results
    assert len(losers) == len(results) - 1
    assert all(r["body"].get("outcome") == "conflict_envelope_mismatch" for r in losers)
    assert client.get_job(j)["body"]["state"] == "WAITING_EVENT"

    aid = client.get_job(j)["body"]["pending_approval_id"]

    client.approve(j, aid, event_id="cp-fresh-" + uuid.uuid4().hex[:8])

    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"


def test_event_payload_boolean_cannot_be_replayed_as_number(client):
    jid = client.create_job("types", idempotency_key=uuid.uuid4().hex)["body"]["job_id"]

    wait_for_state(client, jid, {"WAITING_EVENT"})

    key = uuid.uuid4().hex

    try:
        assert (
            client.send_event(jid, key, "test_event", {"value": True})["status"] == 200
        )

        duplicate = client.send_event(jid, key, "test_event", {"value": 1})

        assert duplicate["status"] == 409
        assert duplicate["body"]["outcome"] == "conflict_envelope_mismatch"
    finally:
        client.cancel(jid)
        wait_for_state(client, jid, {"CANCELLED"})
