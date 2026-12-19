import threading
import uuid

from .helpers import wait_for_state


def test_idempotent_creation(client):
    key = "itest-" + uuid.uuid4().hex

    a = client.create_job("u1", idempotency_key=key)["body"]
    b = client.create_job("u1", idempotency_key=key)["body"]

    assert a["job_id"] == b["job_id"]
    assert b.get("idempotent_replay") is True


def test_concurrent_idempotent_creation(client):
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

    assert statuses == [202, 409], statuses

    winner = [o for o in outcomes.values() if o["status"] == 202]
    loser = [o for o in outcomes.values() if o["status"] == 409]

    assert len(winner) == 1 and len(loser) == 1

    jid = winner[0]["body"]["job_id"]

    assert client.get_job(jid)["body"]["job_id"] == jid


def test_idempotency_terminal_not_rerun(client):
    key = "itest-term-" + uuid.uuid4().hex[:8]

    r = client.create_job("u1", idempotency_key=key, job_class="short")

    assert r["status"] == 202

    jid = r["body"]["job_id"]

    wait_for_state(client, jid, {"WAITING_EVENT"})

    aid = client.get_job(jid)["body"]["pending_approval_id"]

    client.approve(jid, aid)

    assert client.wait_for_terminal(jid, timeout=60)["state"] == "SUCCEEDED"

    repost = client.create_job("u1", idempotency_key=key, job_class="short")

    assert repost["status"] == 200, repost
    assert repost["body"]["state"] == "SUCCEEDED"
    assert repost["body"].get("terminal") is True
    assert client.get_job(jid)["body"]["state"] == "SUCCEEDED"


def test_idempotency_payload_mismatch_409(client):
    key = "itest-409-" + uuid.uuid4().hex[:8]

    a = client.create_job("u1", idempotency_key=key, request="idea-A")

    assert a["status"] in (200, 202)

    jid = a["body"]["job_id"]
    b = client.create_job("u1", idempotency_key=key, request="idea-B")

    assert b["status"] == 409, b
    assert client.get_job(jid)["body"]["job_id"] == jid


def test_idempotency_deadline_seconds_mismatch_409(client):
    key = "itest-409-dl-" + uuid.uuid4().hex[:8]

    a = client.create_job("u1", idempotency_key=key, deadline_seconds=300)

    assert a["status"] in (200, 202), a

    jid = a["body"]["job_id"]
    b = client.create_job("u1", idempotency_key=key, deadline_seconds=600)

    assert b["status"] == 409, b
    assert client.get_job(jid)["body"]["job_id"] == jid


def test_admission_202_is_confirmed(client):
    r = client.create_job(
        "u1", idempotency_key="itest-202-" + uuid.uuid4().hex[:8], job_class="short"
    )

    assert r["status"] == 202, r

    jid = r["body"]["job_id"]

    assert client.get_job(jid)["body"]["job_id"] == jid

    wait_for_state(client, jid, {"WAITING_EVENT"})

    aid = client.get_job(jid)["body"]["pending_approval_id"]

    client.approve(jid, aid)

    assert client.wait_for_terminal(jid, timeout=60)["state"] == "SUCCEEDED"


def test_admission_replay_authoritative(client):
    key = "itest-arp-" + uuid.uuid4().hex[:8]

    r = client.create_job("u-arp", idempotency_key=key, job_class="short")

    assert r["status"] in (202, 429), r

    repost = client.create_job("u-arp", idempotency_key=key, job_class="short")

    assert repost["body"].get("idempotent_replay") is True, repost

    if r["status"] == 202:
        assert repost["status"] == 200, repost
        assert repost["body"].get("admission") in ("admitted", "pending"), repost
    else:
        assert repost["status"] == 200, repost
        assert repost["body"].get("state") == "REJECTED", repost
        assert repost["body"].get("terminal") is True, repost
