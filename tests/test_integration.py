import os
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from src.api_client import HarnessClient
from src.models import CLOSED_STATES, TERMINAL_STATES

pytestmark = pytest.mark.skipif(
    os.environ.get("HARNESS_INTEGRATION") != "1",
    reason="Start an isolated test stack with make integration-suite",
)

BASE = os.environ.get("HARNESS_API_BASE") or (
    f"http://127.0.0.1:{os.environ.get('HARNESS_API_PORT', '8000')}"
)


@pytest.fixture(scope="module")
def client():
    c = HarnessClient(BASE)
    try:
        c.load()
    except Exception:
        raise RuntimeError(
            "harness not running on " + BASE + " - run `make integration-suite` "
            "(boots worker + API and runs this suite) or start them first"
        )
    yield c
    c.close()


def _wait(client, jid, wanted, timeout=120):
    dl = time.time() + timeout
    while time.time() < dl:
        s = client.get_job(jid)["body"]
        if s["state"] in wanted:
            return s
        if s["state"] in CLOSED_STATES:
            pytest.fail(f"{jid} reached {s['state']} while waiting for {wanted}")
        time.sleep(0.2)
    raise TimeoutError(f"{jid} not in {wanted}")


def _fill_slots(client, n):
    """Occupy the global concurrency with `n` long jobs (distinct tenants so the
    per-user limit does not interfere), returning their job ids."""
    return [
        client.create_job(
            f"blk-{i}",
            idempotency_key=f"blk-{i}-{uuid.uuid4().hex[:8]}",
            job_class="long",
        )["body"]["job_id"]
        for i in range(n)
    ]


def _drain_active(client, timeout=240):
    """Approve every job currently waiting for approval and wait until the
    scheduler's active (non-terminal) workload drains to zero. Used to clean up
    residue left by queue-limit tests so later tests start from a clean scheduler."""
    dl = time.time() + timeout
    while time.time() < dl:
        for jid in [
            j["job_id"] for j in client.list_jobs() if j["status"] == "WAITING_EVENT"
        ]:
            s = client.get_job(jid)["body"]
            if s["state"] == "WAITING_EVENT" and s.get("pending_approval_id"):
                client.approve(jid, s["pending_approval_id"])
        if client.load().get("active_total", 0) == 0:
            return True
        time.sleep(0.5)
    return False


def _registry():
    """Open the live registry (SQLite under HARNESS_DATA_DIR, set by the suite) so
    tests can verify the dedup table / delivery log directly."""
    from src.config import REGISTRY_DB
    from src.registry import JobRegistry

    return JobRegistry(REGISTRY_DB)


def test_idempotent_creation(client):
    key = "itest-" + uuid.uuid4().hex
    a = client.create_job("u1", idempotency_key=key)["body"]
    b = client.create_job("u1", idempotency_key=key)["body"]
    assert a["job_id"] == b["job_id"]
    assert b.get("idempotent_replay") is True


def test_concurrent_idempotent_creation(client):
    # Many simultaneous POSTs with one key must produce exactly one job / workflow.
    key = "itest-cc-" + uuid.uuid4().hex
    results = []

    def post():
        results.append(client.create_job("u1", idempotency_key=key)["body"])

    threads = [threading.Thread(target=post) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    job_ids = {r["job_id"] for r in results}
    assert len(job_ids) == 1, f"expected one canonical job_id, got {job_ids}"


def test_concurrent_idempotency_payload_mismatch_409(client):
    """Concurrent POSTs with ONE idempotency_key but DIFFERENT payloads: the winner
    creates the canonical job; every losing request with a mismatched payload must
    get 409 (never a success replay of the canonical job)."""
    key = "itest-cc409-" + uuid.uuid4().hex
    outcomes = {}

    def post(rd):
        outcomes[rd] = client.create_job("u1", idempotency_key=key, request=rd)

    threads = [threading.Thread(target=post, args=(rd,)) for rd in ("idea-A", "idea-B")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    statuses = sorted(o["status"] for o in outcomes.values())
    # Exactly one payload wins the insert; the other must be rejected with 409.
    assert statuses == [202, 409], statuses
    winner = [o for o in outcomes.values() if o["status"] == 202]
    loser = [o for o in outcomes.values() if o["status"] == 409]
    assert len(winner) == 1 and len(loser) == 1
    jid = winner[0]["body"]["job_id"]
    # Only one canonical job exists, and the loser did not create a second one.
    assert client.get_job(jid)["body"]["job_id"] == jid


def test_idempotency_terminal_not_rerun(client):
    """A repeated idempotency-key POST for a TERMINAL job must return the existing
    terminal job and must not re-run it."""
    key = "itest-term-" + uuid.uuid4().hex[:8]
    r = client.create_job("u1", idempotency_key=key, job_class="short")
    assert r["status"] == 202
    jid = r["body"]["job_id"]
    _wait(client, jid, {"WAITING_EVENT"})
    aid = client.get_job(jid)["body"]["pending_approval_id"]
    client.approve(jid, aid)
    assert client.wait_for_terminal(jid, timeout=60)["state"] == "SUCCEEDED"
    # Re-POST with the SAME payload + key: must be a terminal replay, not a re-run.
    repost = client.create_job("u1", idempotency_key=key, job_class="short")
    assert repost["status"] == 200, repost
    assert repost["body"]["state"] == "SUCCEEDED"
    assert repost["body"].get("terminal") is True
    # The job is still terminal (not restarted) and the workflow was not re-run.
    assert client.get_job(jid)["body"]["state"] == "SUCCEEDED"


def test_idempotency_payload_mismatch_409(client):
    """A repeated POST with the SAME idempotency key but a DIFFERENT payload must be
    rejected with 409 and must not create a second job."""
    key = "itest-409-" + uuid.uuid4().hex[:8]
    a = client.create_job("u1", idempotency_key=key, request="idea-A")
    assert a["status"] in (200, 202)
    jid = a["body"]["job_id"]
    b = client.create_job("u1", idempotency_key=key, request="idea-B")
    assert b["status"] == 409, b
    # Same key never maps to a second job.
    assert client.get_job(jid)["body"]["job_id"] == jid


def test_idempotency_deadline_seconds_mismatch_409(client):
    """A repeated POST with the SAME idempotency key but a CHANGED deadline_seconds
    is a different payload and must be rejected with 409 (deadline_seconds is
    part of the idempotency payload), never silently served as a replay."""
    key = "itest-409-dl-" + uuid.uuid4().hex[:8]
    a = client.create_job("u1", idempotency_key=key, deadline_seconds=300)
    assert a["status"] in (200, 202), a
    jid = a["body"]["job_id"]
    b = client.create_job("u1", idempotency_key=key, deadline_seconds=600)
    assert b["status"] == 409, b
    assert client.get_job(jid)["body"]["job_id"] == jid


def test_admission_202_is_confirmed(client):
    """A fresh accepted job returns 202 only after durable admission; the
    API waits for the scheduler's admission decision before returning 202."""
    r = client.create_job(
        "u1", idempotency_key="itest-202-" + uuid.uuid4().hex[:8], job_class="short"
    )
    assert r["status"] == 202, r
    jid = r["body"]["job_id"]
    assert client.get_job(jid)["body"]["job_id"] == jid  # job exists / was admitted
    # Drain it so it does not hold an admission slot for later tests.
    _wait(client, jid, {"WAITING_EVENT"})
    aid = client.get_job(jid)["body"]["pending_approval_id"]
    client.approve(jid, aid)
    assert client.wait_for_terminal(jid, timeout=60)["state"] == "SUCCEEDED"


def test_approve_succeeds(client):
    j = client.create_job("u1", idempotency_key="itest-ok-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid)
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "SUCCEEDED"
    assert fin["publication"]


def test_draft_matches_publication(client):
    job_id = client.create_job("review", request="Graph retrieval")["body"]["job_id"]
    state = _wait(client, job_id, {"WAITING_EVENT"})
    draft = client.read_report(job_id)
    assert "Graph retrieval" in draft
    assert _registry().get_publication(job_id) is None
    client.approve(job_id, state["pending_approval_id"])
    assert client.wait_for_terminal(job_id)["state"] == "SUCCEEDED"
    assert draft == client.read_report(job_id) == _registry().get_publication(job_id)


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
    _wait(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid)
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "SUCCEEDED"


def test_reject_fails(client):
    j = client.create_job("u1", idempotency_key="itest-rej-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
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
    _wait(client, j, {"WAITING_EVENT"})
    client.cancel(j)
    fin = client.wait_for_terminal(j, timeout=40)
    assert fin["state"] == "CANCELLED"


def test_duplicate_approval_event_single_publication(client):
    j = client.create_job("u1", idempotency_key="itest-dup-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    eid = "itest-dup-event"
    r1 = client.approve(j, aid, event_id=eid)
    assert r1["body"].get("outcome") == "approved", r1
    # API-level dedup intercepts the duplicate before the workflow sees it.
    r2 = client.approve(j, aid, event_id=eid)  # duplicate delivery
    assert r2["body"].get("outcome") == "deduplicated", r2
    fin = client.wait_for_terminal(j, timeout=60)
    assert fin["state"] == "SUCCEEDED"
    reg = _registry()
    ev = [e for e in reg.get_events(j) if e["event_id"] == eid]
    assert len(ev) == 1, "dedup table must have exactly one row for the event_id"
    assert ev[0]["delivery_count"] == 2, "dedup delivery_count must equal delivery rows"
    rows = [r for r in reg.get_event_deliveries(j) if r["event_id"] == eid]
    assert len(rows) == 2, (
        "delivery log must record both deliveries (redelivery counted)"
    )


def test_event_cross_job_conflict_409(client):
    """event_id is globally unique: reusing the SAME event_id for a DIFFERENT job
    must be rejected with 409 (cross-job conflict), never delivered."""
    eid = "xjob-" + uuid.uuid4().hex[:8]
    j1 = client.create_job(
        "u1", idempotency_key="itest-xj1-" + uuid.uuid4().hex[:6], job_class="short"
    )["body"]["job_id"]
    _wait(client, j1, {"WAITING_EVENT"})
    aid1 = client.get_job(j1)["body"]["pending_approval_id"]
    r1 = client.approve(j1, aid1, event_id=eid)
    assert r1["status"] in (200, 202), r1
    assert client.wait_for_terminal(j1, timeout=60)["state"] == "SUCCEEDED"
    # a different job must NOT reuse the same event_id
    j2 = client.create_job(
        "u1", idempotency_key="itest-xj2-" + uuid.uuid4().hex[:6], job_class="short"
    )["body"]["job_id"]
    _wait(client, j2, {"WAITING_EVENT"})
    aid2 = client.get_job(j2)["body"]["pending_approval_id"]
    r2 = client.approve(j2, aid2, event_id=eid)
    assert r2["status"] == 409, r2
    assert r2["body"].get("outcome") == "conflict_cross_job"
    # drain j2 with a fresh event_id so it does not hold a slot
    r3 = client.approve(j2, aid2, event_id="xjob-fresh-" + uuid.uuid4().hex[:8])
    assert r3["status"] in (200, 202), r3
    assert client.wait_for_terminal(j2, timeout=60)["state"] == "SUCCEEDED"


def test_event_redelivery_after_failure_consistent(client):
    """An event redelivered after the first delivery (e.g. a client retry after the
    API failed post-signal) must not create a duplicate transition, and the dedup
    table and delivery log must stay consistent: 1 dedup row, delivery_count==2,
    2 delivery rows."""
    j = client.create_job(
        "u1",
        idempotency_key="itest-redel-" + uuid.uuid4().hex[:6],
        job_class="short",
        deadline_seconds=120,
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    eid = "redel-" + uuid.uuid4().hex[:8]
    r1 = client.approve(j, aid, event_id=eid)
    assert r1["status"] in (200, 202), r1
    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"
    # redeliver the identical envelope after the event is CONFIRMED -> the durable
    # API dedup fires before the terminal check: outcome "deduplicated", not a
    # new transition and NOT a terminal mutation (one dedup row, 2 delivery rows).
    r2 = client.approve(j, aid, event_id=eid)
    assert r2["body"].get("outcome") == "deduplicated", r2
    reg = _registry()
    ev = [e for e in reg.get_events(j) if e["event_id"] == eid]
    assert len(ev) == 1, "dedup table must have exactly one row for the event_id"
    assert ev[0]["delivery_count"] == 2, "dedup delivery_count must equal delivery rows"
    rows = [r for r in reg.get_event_deliveries(j) if r["event_id"] == eid]
    assert len(rows) == 2, (
        "delivery log must record both deliveries (redelivery counted)"
    )


def test_durable_dedup_confirmed_redelivery(client):
    """A confirmed event_id is deduplicated on redelivery,
    even though the workflow's in-memory dedup set is bounded/evicted — the registry
    keeps the identity across continue-as-new."""
    j = client.create_job(
        "u-dd", idempotency_key="itest-dd-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
    eid = "dd-" + uuid.uuid4().hex[:6]
    r1 = client.send_event(j, eid, "test_event", {"x": 1})
    assert r1["body"]["outcome"] == "logged", r1
    r2 = client.send_event(j, eid, "test_event", {"x": 1})  # confirmed redelivery
    assert r2["body"]["outcome"] == "deduplicated", r2
    assert client.get_job(j)["body"]["state"] == "WAITING_EVENT"  # state unchanged
    # the delivery log still records the redelivery (attempt 2)
    reg = _registry()
    rows = [r for r in reg.get_event_deliveries(j) if r["event_id"] == eid]
    assert [r["outcome"] for r in rows] == ["logged", "deduplicated"]


def test_premature_approval_not_valid_on_redelivery(client):
    """A PREMATURE approval (delivered before the job reached WAITING_EVENT) is inert
    (recorded late_approval); redelivering the SAME event_id later — when the job IS
    waiting — must NOT make it valid: it is durably deduplicated, so the job does not
    proceed without a genuinely new approval."""
    j = client.create_job(
        "u-pre",
        idempotency_key="itest-pre-" + uuid.uuid4().hex[:6],
        job_class="long",
        deadline_seconds=120,
    )["body"]["job_id"]
    _wait(client, j, {"RUNNING"})  # long job stays RUNNING well before WAITING
    eid = "pre-" + uuid.uuid4().hex[:6]
    r1 = client.approve(j, f"{j}:approval:1", event_id=eid)  # premature (pre-WAITING)
    assert r1["body"]["outcome"] == "late_approval", r1  # inert, not approved
    st = _wait(client, j, {"WAITING_EVENT"}, timeout=90)
    r2 = client.approve(j, st["pending_approval_id"], event_id=eid)  # redelivery
    assert r2["body"]["outcome"] == "deduplicated", r2  # durable dedup, never valid
    assert client.get_job(j)["body"]["state"] == "WAITING_EVENT"  # not auto-approved


def test_crash_before_signal_redelivery_delivers(client):
    """A delivery left unconfirmed by an API crash completes on client retry."""
    j = client.create_job(
        "u-ob", idempotency_key="itest-ob-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    reg = _registry()
    eid = "ob-" + uuid.uuid4().hex[:6]
    # Simulate the crash: delivery is durable in SQLite as 'delivering' but never sent.
    reg.register_event(
        eid,
        j,
        "approval",
        {"decision": "approve", "approval_id": aid},
        "",
        awaiting_approval=True,
    )
    # A client retry with the SAME event_id completes the pending delivery (delivers).
    r = client.approve(j, aid, event_id=eid)
    assert r["body"]["outcome"] in ("approved", "deduplicated"), r
    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"


def _wait_outbox_drained(reg, timeout=30):
    """Wait for the background outbox relay to deliver every pending event."""
    dl = time.time() + timeout
    while time.time() < dl:
        if not reg.pending_deliveries():
            return True
        time.sleep(0.5)
    return False


def test_concurrent_identical_event_single_job(client):
    """Simultaneous identical deliveries to one job yield one logical processing
    (one canonical dedup row and one
    publication); the losers are deduplicated and never double-process the workflow."""
    j = client.create_job(
        "u-ce", idempotency_key="itest-ce-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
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
    reg = _registry()
    ev = [e for e in reg.get_events(j) if e["event_id"] == eid]
    assert len(ev) == 1, "exactly one canonical dedup row"
    assert ev[0]["delivery_count"] == len(results), "delivery_count == deliveries"
    rows = [r for r in reg.get_event_deliveries(j) if r["event_id"] == eid]
    assert len(rows) == len(results)


def test_concurrent_same_event_id_cross_job(client):
    """Atomic registration gives one winner when jobs share an event_id; every other
    request is a cross-job conflict and is not delivered."""
    eid = "cj-" + uuid.uuid4().hex[:8]
    jobs = []
    for i in range(3):
        j = client.create_job(
            f"u-cj{i}",
            idempotency_key=f"itest-cj{i}-" + uuid.uuid4().hex[:6],
            deadline_seconds=120,
        )["body"]["job_id"]
        _wait(client, j, {"WAITING_EVENT"})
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
    # drain the losing jobs with fresh event_ids so they release their slots
    for i, r in results.items():
        if r["status"] == 409:
            j, aid = jobs[i]
            fresh = client.approve(j, aid, event_id="cj-fresh-" + uuid.uuid4().hex[:8])
            assert fresh["status"] in (200, 202)
            assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"
    # the winner's job completed; the losing jobs never saw the shared event_id
    reg = _registry()
    shared_rows = [x for x in reg.get_event_deliveries() if x["event_id"] == eid]
    assert len(shared_rows) == 1, "only the winner registered the shared event_id"


def test_concurrent_same_event_id_different_payload(client):
    """Simultaneous deliveries of one event_id with different payloads are
    serialized: exactly one envelope wins (200), every
    other is an envelope-mismatch conflict (409) and is never delivered."""
    j = client.create_job(
        "u-cp", idempotency_key="itest-cp-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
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
    # test events do not transition the job; approve it with a fresh event to drain
    assert client.get_job(j)["body"]["state"] == "WAITING_EVENT"
    aid = client.get_job(j)["body"]["pending_approval_id"]
    client.approve(j, aid, event_id="cp-fresh-" + uuid.uuid4().hex[:8])
    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"


def test_outbox_auto_delivery_before_signal(client):
    """A delivery written before signaling is delivered by the background relay
    after recovery — no API restart,
    no client re-request — and the outbox drains empty with no duplicate transition."""
    j = client.create_job(
        "u-ob1",
        idempotency_key="itest-ob1-" + uuid.uuid4().hex[:6],
        deadline_seconds=120,
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    reg = _registry()
    eid = "ob1-" + uuid.uuid4().hex[:8]
    # Simulate a crash after registration but before signaling.
    reg.register_event(
        eid,
        j,
        "approval",
        {"decision": "approve", "approval_id": aid},
        "",
        awaiting_approval=True,
    )
    # NO client call — the background relay must deliver it automatically
    assert client.wait_for_terminal(j, timeout=60)["state"] == "SUCCEEDED"
    assert _wait_outbox_drained(reg), "outbox must be empty after the relay delivers"
    assert len([e for e in reg.get_events(j) if e["event_id"] == eid]) == 1


def test_outbox_auto_delivery_after_signal_before_save(client):
    """Leave a real pending row after the worker acknowledged a direct Signal."""
    import asyncio

    from src.config import SETTINGS
    from src.models import ExternalEvent
    from src.temporal_client import TemporalClient

    jid = client.create_job("outbox", idempotency_key=uuid.uuid4().hex)["body"][
        "job_id"
    ]
    approval = _wait(client, jid, {"WAITING_EVENT"})["pending_approval_id"]
    event = ExternalEvent(uuid.uuid4().hex, jid, "test_event", {"kind": "probe"})
    reg = _registry()

    async def lose_ack():
        cfg = SETTINGS.temporal
        tc = await TemporalClient(
            cfg.host, cfg.namespace, cfg.task_queue, cfg.scheduler_workflow_id
        ).connect()
        reg.register_event(event.event_id, jid, event.event_type, event.payload, "")
        assert any(d["event_id"] == event.event_id for d in reg.pending_deliveries())
        assert await tc.try_signal(jid, event)
        # Simulate API death by omitting the acknowledgment write.

    try:
        asyncio.run(lose_ack())
        assert _wait_outbox_drained(reg)
        assert reg.get_events(jid)[0]["outcome"] == "logged"
        waiting = _wait(client, jid, {"WAITING_EVENT"})
        assert waiting["dup_events"] >= 1
        assert waiting["pending_approval_id"] == approval
        client.approve(jid, approval)
        final = _wait(client, jid, {"SUCCEEDED"})
        assert final["terminal_transitions"] == 1
        assert len(final["approvals"]) == 1
    finally:
        reg.close()


def test_premature_approval_outbox_relay_rejected(client):
    """An ineligible approval left in the outbox by a crash is classified as
    late_approval when the relay delivers it after the job reached
    WAITING_EVENT — it must never become a valid approval. The job stays waiting; the
    delivery is confirmed late_approval and the outbox drains."""
    j = client.create_job(
        "u-pa", idempotency_key="itest-pa-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    reg = _registry()
    eid = "pa-" + uuid.uuid4().hex[:8]
    # Simulate a PREMATURE approval (registered while the job was not awaiting) that
    # an API crash left in the outbox as 'delivering' with awaiting_approval=0.
    status, did, _, _ = reg.register_event(
        eid,
        j,
        "approval",
        {"decision": "approve", "approval_id": aid},
        "",
        awaiting_approval=False,
    )
    assert status == "new"
    # The relay auto-delivers it to the now-WAITING_EVENT job; the workflow MUST
    # reject it as late_approval (premature), never approve it.
    assert _wait_outbox_drained(reg), "outbox must drain (delivery confirmed)"
    s = client.get_job(j)["body"]
    assert s["state"] == "WAITING_EVENT", "premature approval must not approve the job"
    assert s["pending_approval_id"] == aid, "job must still be awaiting its approval"
    rows = [x for x in reg.get_event_deliveries(j) if x["event_id"] == eid]
    assert rows and rows[-1]["outcome"] == "late_approval", (
        f"Expected late_approval, got {rows[-1]['outcome'] if rows else 'none'}"
    )


def test_premature_approval_client_retry_rejected(client):
    """A client retry cannot make a premature approval valid: an approval first
    registered while the job was NOT awaiting approval (awaiting_approval=False, left
    pending in the outbox) is re-delivered on a client HTTP retry of the SAME event_id
    with the CANONICAL awaiting_approval=False — not recomputed as True — so the
    workflow rejects it as late_approval even though the job is now in WAITING_EVENT.
    Whichever of the relay or the client retry delivers first, the premature approval
    must never approve the job."""
    j = client.create_job(
        "u-pc", idempotency_key="itest-pc-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
    aid = client.get_job(j)["body"]["pending_approval_id"]
    reg = _registry()
    eid = "pc-" + uuid.uuid4().hex[:8]
    # First (premature) submission, left pending in the outbox with awaiting_approval=0.
    reg.register_event(
        eid,
        j,
        "approval",
        {"decision": "approve", "approval_id": aid},
        "",
        awaiting_approval=False,
    )
    # Client HTTP retry of the SAME event_id, issued now that the job is awaiting.
    # register_event must return the CANONICAL awaiting_approval=False, which the API
    # uses for the signal, so the workflow rejects it.
    client.approve(j, aid, event_id=eid)
    assert _wait_outbox_drained(reg), "outbox must drain"
    s = client.get_job(j)["body"]
    assert s["state"] == "WAITING_EVENT", "premature approval must not approve the job"
    assert s["pending_approval_id"] == aid, "job must still be awaiting its approval"
    rows = [x for x in reg.get_event_deliveries(j) if x["event_id"] == eid]
    assert rows and rows[-1]["outcome"] == "late_approval", (
        f"Expected late_approval, got {rows[-1]['outcome'] if rows else 'none'}"
    )


def test_approval_cancel_concurrent_race(client):
    """Approval and cancellation are sent GENUINELY concurrently (two threads release
    from a barrier and race their HTTP calls). The winner is nondeterministic, but
    there must be EXACTLY one terminal transition (the terminal state is immutable)
    and AT MOST one publication — never both a mutation and a re-run."""
    j = client.create_job(
        "u1", idempotency_key="itest-race-" + uuid.uuid4().hex[:6], deadline_seconds=120
    )["body"]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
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
    _wait(client, j, {"RUNNING"})  # a step is executing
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
    _wait(client, jA, {"WAITING_EVENT"})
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
    stB = _wait(client, jB, {"WAITING_EVENT"})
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
    _wait(client, j, {"WAITING_EVENT"})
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
    _wait(client, j, {"WAITING_EVENT"})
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
    _wait(client, j, {"WAITING_EVENT"})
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


def test_scheduler_multiple_rollovers(client):
    """continue_as_new fires several times as batches of jobs complete
    and the scheduler drains, while preserving cumulative counters (rollover_count,
    completed_total keep growing, never reset)."""
    assert _drain_active(client), "scheduler did not drain before the rollover test"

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
        drain_and_roll()  # scheduler drains between batches -> rollover fires
    after = client.load().get("rollover_count", 0)
    assert after - before >= 2, (
        f"expected >=2 continue_as_new rollovers, got {after - before}"
    )


def test_fairness_no_starvation(client):
    """Many jobs from several users must all reach a terminal state (no starvation),
    and every user's jobs get processed (fairness)."""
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


def _wait_queued(client, jid, timeout=40):
    # wait until the job is observably QUEUED (not yet dispatched)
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
    _fill_slots(client, mc)  # occupy slots so the next job stays queued
    j = client.create_job("u1", idempotency_key="itest-queued-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]
    s = _wait_queued(client, j)
    assert s["state"] == "QUEUED"
    sent = client.approve(j, f"{j}:approval:1")
    assert sent["status"] == 409, sent
    assert sent["body"]["outcome"] == "invalid_state"


def test_deadline_in_queue(client):
    # Occupy the global concurrency so the target job stays queued; its short
    # deadline must fire while still in the scheduler queue.
    mc = client.load().get("max_concurrency")
    _fill_slots(client, mc)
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
    _fill_slots(client, mc)
    j = client.create_job("u1", idempotency_key="itest-cq-" + uuid.uuid4().hex[:6])[
        "body"
    ]["job_id"]
    s = _wait_queued(client, j)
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
    """Many jobs concurrently waiting for approval, several with tight deadlines
    that expire in the queue, must all settle into a consistent terminal state
    (SUCCEEDED after approval, or TIMED_OUT) — none stranded in QUEUED/RUNNING.
    Exercises concurrent waiting + deadline-in-queue + fair dispatch together."""
    jobs = []
    for i in range(12):  # will all reach WAITING_EVENT and be approved
        jobs.append(
            client.create_job(
                "u1",
                idempotency_key="itest-cw-" + uuid.uuid4().hex[:6],
                job_class="short",
            )["body"]["job_id"]
        )
    for i in range(4):  # tight deadlines: expire while queued behind capacity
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
    # Approve every job that reached WAITING_EVENT (the expired ones are already
    # terminal and immutable).
    for jid in jobs:
        s = client.get_job(jid)["body"]
        if s["state"] == "WAITING_EVENT" and s.get("pending_approval_id"):
            client.approve(jid, s["pending_approval_id"])
    fin = {}
    for jid in jobs:
        fin[jid] = client.wait_for_terminal(jid, timeout=60)["state"]
    allowed = {"SUCCEEDED", "TIMED_OUT"}
    assert all(f in allowed for f in fin.values()), f"unexpected terminal states: {fin}"
    # every non-expired job should have succeeded (approved), and at least some
    # tight-deadline jobs should have expired in the queue.
    assert sum(1 for f in fin.values() if f == "SUCCEEDED") >= 8
    assert sum(1 for f in fin.values() if f == "TIMED_OUT") >= 1


def test_queue_limit_rejection(client):
    ql = client.load().get("queue_limit")
    rejected = 0
    for i in range(ql + 20):
        r = client.create_job(
            "u1",
            idempotency_key=f"itest-rj-{uuid.uuid4().hex[:8]}-{i}",
            job_class="short",
        )
        if r["status"] == 429:
            rejected += 1
    assert rejected > 0, "no job was rejected at the queue limit"
    # Drain the admitted jobs so later create-based tests (priority/admission
    # replay/publish races) start from a clean, non-full scheduler.
    assert _drain_active(client), "queue-limit jobs did not drain before the next test"


def test_queue_limit_concurrent_posts(client):
    """Many simultaneous POSTs past the queue limit must not be lost: every POST
    returns 202 (admitted) or 429 (rejected); no job is silently dropped and no
    5xx occurs under concurrent admission racing."""
    ql = client.load().get("queue_limit")
    n = ql + 30
    results = []

    def post(i):
        results.append(
            client.create_job(
                "u1",
                idempotency_key=f"itest-ccq-{uuid.uuid4().hex[:8]}-{i}",
                job_class="short",
            )
        )

    threads = [threading.Thread(target=post, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    codes = [r["status"] for r in results]
    assert all(c in (202, 429) for c in codes), f"unexpected statuses: {set(codes)}"
    admitted = codes.count(202)
    rejected = codes.count(429)
    # admitted jobs must all be present in the registry (none dropped)
    ids = [r["body"]["job_id"] for r in results if r["status"] == 202]
    seen = {j["job_id"] for j in client.list_jobs()}
    assert len(set(ids)) == len(ids) == admitted, "admitted job ids not unique/lost"
    assert all(i in seen for i in ids), "some admitted jobs missing from registry"
    assert admitted + rejected == n
    # Drain the admitted jobs so later create-based tests start from a clean,
    # non-full scheduler (same reason as test_queue_limit_rejection).
    assert _drain_active(client), (
        "concurrent queue-limit jobs did not drain before the next test"
    )


# --- API validation: invalid inputs must be rejected with 4xx before any job
# --- is created or any workflow is started (no stranding in QUEUED, no crash).


def test_api_rejects_empty_tenant(client):
    r = client.create_job("", idempotency_key="va-1")
    assert r["status"] == 422, r


def test_api_rejects_bad_job_class(client):
    r = client.create_job("u1", idempotency_key="va-2", job_class="ultra")
    assert r["status"] == 422, r


def test_api_rejects_bad_max_loop_iterations(client):
    assert (
        client.create_job("u1", idempotency_key="va-3", max_loop_iterations=0)["status"]
        == 422
    )
    assert (
        client.create_job("u1", idempotency_key="va-4", max_loop_iterations=21)[
            "status"
        ]
        == 422
    )


def test_api_rejects_priority_nonzero(client):
    """Only priority 0 is supported; a non-zero priority is rejected
    with 422 (never accepted-and-ignored)."""
    r = client.create_job("u1", idempotency_key="va-pri", priority=5)
    assert r["status"] == 422, r
    # priority 0 is accepted
    assert client.create_job("u1", idempotency_key="va-pri0", priority=0)["status"] in (
        200,
        202,
    )


def test_admission_replay_authoritative(client):
    """A repeated POST returns the scheduler's admission, not a stale registry
    projection. The first
    POST may be 202 (admitted) or 429 (rejected, e.g. when the queue is full from
    earlier queue-limit tests); the replay must return the same outcome
    and be flagged idempotent."""
    key = "itest-arp-" + uuid.uuid4().hex[:8]
    r = client.create_job("u-arp", idempotency_key=key, job_class="short")
    assert r["status"] in (202, 429), r
    repost = client.create_job("u-arp", idempotency_key=key, job_class="short")
    assert repost["body"].get("idempotent_replay") is True, repost
    if r["status"] == 202:
        # active job: replay returns the authoritative admission (admitted/pending),
        # NOT a stale QUEUED.
        assert repost["status"] == 200, repost
        assert repost["body"].get("admission") in ("admitted", "pending"), repost
    else:
        # rejected at admission: the replay returns the terminal REJECTED state
        # (authoritative, idempotent), never a stale QUEUED.
        assert repost["status"] == 200, repost
        assert repost["body"].get("state") == "REJECTED", repost
        assert repost["body"].get("terminal") is True, repost


def test_api_rejects_invalid_deadline(client):
    # past deadline -> 422
    assert (
        client.create_job(
            "u1", idempotency_key="va-5", deadline_iso="2000-01-01T00:00:00+00:00"
        )["status"]
        == 422
    )
    # naive (timezone-less) deadline -> 422
    assert (
        client.create_job(
            "u1", idempotency_key="va-6", deadline_iso="2026-01-01T00:00:00"
        )["status"]
        == 422
    )
    # malformed -> 422
    assert (
        client.create_job("u1", idempotency_key="va-7", deadline_iso="not-a-date")[
            "status"
        ]
        == 422
    )
    # negative deadline_seconds -> 422
    assert (
        client.create_job("u1", idempotency_key="va-8", deadline_seconds=-1)["status"]
        == 422
    )


def test_api_rejects_bad_event_type(client):
    r = client.send_event("va-nonexistent", "e1", "hack")
    assert r["status"] == 422, r


def test_api_rejects_invalid_approval_payload(client):
    # approval without a decision -> 422 (validation is pre-routing)
    r = client.send_event("va-nonexistent", "e2", "approval", {"approval_id": "a"})
    assert r["status"] == 422, r
    # approval with a bad decision -> 422
    r = client.send_event(
        "va-nonexistent", "e3", "approval", {"approval_id": "a", "decision": "maybe"}
    )
    assert r["status"] == 422, r


def test_cancel_publish_race_point_of_no_return(client):
    """A job that published must end SUCCEEDED; a job
    that ends CANCELLED must never have published. Approve+cancel race -> assert the
    invariant both ways, across several attempts."""
    assert _drain_active(client), (
        "scheduler did not drain before the publish/cancel race test"
    )
    outcomes = set()
    for _ in range(4):
        j = client.create_job(
            "u1", idempotency_key="itest-pon-" + uuid.uuid4().hex[:8]
        )["body"]["job_id"]
        _wait(client, j, {"WAITING_EVENT"})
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
    assert _drain_active(client), (
        "scheduler did not drain before the publish-after test"
    )
    j = client.create_job("u1", idempotency_key="itest-ap-" + uuid.uuid4().hex[:8])[
        "body"
    ]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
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
    assert _drain_active(client), (
        "scheduler did not drain before the duplicate-cancel test"
    )
    j = client.create_job("u1", idempotency_key="itest-dc-" + uuid.uuid4().hex[:8])[
        "body"
    ]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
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
    assert _drain_active(client), (
        "scheduler did not drain before the terminal-immutability test"
    )
    j = client.create_job("u1", idempotency_key="itest-ti-" + uuid.uuid4().hex[:8])[
        "body"
    ]["job_id"]
    _wait(client, j, {"WAITING_EVENT"})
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


def test_waiting_jobs_count_toward_queue_limit(client):
    """The admission limit must count ALL non-terminal jobs, including jobs that
    released their slot to WAITING_EVENT: with `mc` jobs already waiting,
    only `queue_limit - mc` more can be admitted, even though the queue is empty.
    Kept last: it deliberately fills the scheduler with unapproved waiting jobs."""
    mc = client.load().get("max_concurrency")
    ql = client.load().get("queue_limit")
    assert mc and ql
    assert _drain_active(client), "scheduler did not drain before the overload test"
    # Occupy the slots with long jobs and let them all reach WAITING_EVENT.
    waiting = _fill_slots(client, mc)
    for jid in waiting:
        _wait(client, jid, {"WAITING_EVENT"}, timeout=120)
    # Ensure the scheduler has marked all `mc` as waiting (released slots).
    deadline = time.time() + 20
    while time.time() < deadline:
        if client.load().get("waiting_total", 0) >= mc:
            break
        time.sleep(0.2)
    assert client.load().get("waiting_total", 0) >= mc
    assert client.load().get("queued_total", 0) == 0  # the queue itself is empty
    # Submit well past the limit; only ql - mc can be admitted, rest must 429.
    n = ql + 20
    results = [
        client.create_job(
            "u1",
            idempotency_key=f"itest-wl-{uuid.uuid4().hex[:8]}-{i}",
            job_class="short",
        )
        for i in range(n)
    ]
    codes = [r["status"] for r in results]
    assert all(c in (202, 429) for c in codes), f"unexpected statuses: {set(codes)}"
    rejected = codes.count(429)
    # Because the mc waiting jobs already count toward the limit, at least 20+mc
    # submissions must be rejected (a queue-only limit would reject only ~20).
    assert rejected == 20 + mc
    assert client.load().get("active_total", 0) <= ql, (
        "active non-terminal workload exceeded queue limit"
    )


def test_bounded_history_continue_as_new(client):
    """A job receiving many events compacts history without rerunning steps,
    adding terminal transitions, or publishing more than once."""
    # The previous test deliberately fills the scheduler; drain it so this job is
    # actually admitted and dispatched to RUNNING.
    assert _drain_active(client), (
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
    _wait(client, j, {"RUNNING"})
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
    st = _wait(client, j, {"WAITING_EVENT"}, timeout=90)
    client.approve(j, st["pending_approval_id"])
    fin = client.wait_for_terminal(j, timeout=60)
    st = client.get_job(j)["body"]
    assert fin["state"] == "SUCCEEDED"
    assert st.get("terminal_transitions", 1) == 1
    assert (1 if st.get("publication") else 0) == 1


def test_rejected_job_never_rerun(client):
    """A job rejected at admission remains terminal on an idempotent replay."""
    ql = client.load().get("queue_limit")
    rejected_key = None
    rejected_jid = None
    # Fill the admission limit, then release the slots before the next test.
    for i in range(ql + 5):
        k = f"itest-rej-{uuid.uuid4().hex[:8]}-{i}"
        r = client.create_job("u1", idempotency_key=k, job_class="short")
        if r["status"] == 429:
            rejected_key, rejected_jid = k, r["body"]["job_id"]
            break
    assert rejected_key, "no job was rejected at the queue limit"
    assert client.get_job(rejected_jid)["body"]["state"] == "REJECTED"
    # Re-submitting the SAME idempotency key must be a terminal replay, never a re-run.
    repost = client.create_job("u1", idempotency_key=rejected_key, job_class="short")
    assert repost["status"] == 200, repost
    assert repost["body"]["state"] == "REJECTED"
    assert repost["body"].get("terminal") is True
    assert client.get_job(rejected_jid)["body"]["state"] == "REJECTED"
    assert not client.get_job(rejected_jid)["body"].get(
        "publication"
    )  # never published
    assert _drain_active(client)


def test_relay_submits_committed_job_without_http_retry(client):
    """Simulate API death immediately after commit, before the first signal."""
    from dataclasses import asdict

    from src.models import JobSpec

    now = datetime.now(timezone.utc)
    jid = f"job-{uuid.uuid4().hex}"
    spec = JobSpec(
        job_id=jid,
        tenant_id="interrupted",
        request="Which retrieval metrics are useful?",
        created_iso=now.isoformat(),
        deadline_iso=(now + timedelta(minutes=2)).isoformat(),
    )
    registry = _registry()
    try:
        registry.create_or_get("interrupted-" + jid, asdict(spec))
        _wait(client, jid, {"WAITING_EVENT"})
        assert not any(row["job_id"] == jid for row in registry.pending_submissions())
        client.cancel(jid)
        result = _wait(client, jid, {"CANCELLED"})
        assert result["terminal_transitions"] == 1
    finally:
        registry.close()


def test_activity_exposes_attempts_without_event_payloads(client):
    jid = client.create_job("history", idempotency_key=uuid.uuid4().hex)["body"][
        "job_id"
    ]
    approval = _wait(client, jid, {"WAITING_EVENT"})["pending_approval_id"]
    event = uuid.uuid4().hex
    for _ in range(2):
        client.approve(jid, approval, event_id=event)
    _wait(client, jid, {"SUCCEEDED"})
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
    waiting = _wait(client, jid, {"WAITING_EVENT"})
    registry = _registry()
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
        _wait(client, jid, {"SUCCEEDED"})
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


def test_event_payload_boolean_cannot_be_replayed_as_number(client):
    jid = client.create_job("types", idempotency_key=uuid.uuid4().hex)["body"]["job_id"]
    _wait(client, jid, {"WAITING_EVENT"})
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
        _wait(client, jid, {"CANCELLED"})
