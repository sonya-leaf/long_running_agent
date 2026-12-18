import threading
import time
import uuid

from .helpers import drain_active, fill_slots, wait_for_state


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
    assert drain_active(client), "queue-limit jobs did not drain before the next test"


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
    assert drain_active(client), (
        "concurrent queue-limit jobs did not drain before the next test"
    )


def test_waiting_jobs_count_toward_queue_limit(client):
    """The admission limit must count ALL non-terminal jobs, including jobs that
    released their slot to WAITING_EVENT: with `mc` jobs already waiting,
    only `queue_limit - mc` more can be admitted, even though the queue is empty.
    This test fills the scheduler with unapproved waiting jobs."""
    mc = client.load().get("max_concurrency")
    ql = client.load().get("queue_limit")
    assert mc and ql
    assert drain_active(client), "scheduler did not drain before the overload test"
    # Occupy the slots with long jobs and let them all reach WAITING_EVENT.
    waiting = fill_slots(client, mc)
    for jid in waiting:
        wait_for_state(client, jid, {"WAITING_EVENT"}, timeout=120)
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
    assert drain_active(client)
