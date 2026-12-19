def test_api_rejects_empty_tenant(client):
    r = client.create_job("", idempotency_key="va-1")

    assert r["status"] == 422, r


def test_whitespace_key_cannot_group_unrelated_jobs(client):
    assert client.create_job("alice", idempotency_key="  ")["status"] == 422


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
    r = client.create_job("u1", idempotency_key="va-pri", priority=5)

    assert r["status"] == 422, r
    assert client.create_job("u1", idempotency_key="va-pri0", priority=0)["status"] in (
        200,
        202,
    )


def test_api_rejects_invalid_deadline(client):
    assert (
        client.create_job(
            "u1", idempotency_key="va-5", deadline_iso="2000-01-01T00:00:00+00:00"
        )["status"]
        == 422
    )
    assert (
        client.create_job(
            "u1", idempotency_key="va-6", deadline_iso="2026-01-01T00:00:00"
        )["status"]
        == 422
    )
    assert (
        client.create_job("u1", idempotency_key="va-7", deadline_iso="not-a-date")[
            "status"
        ]
        == 422
    )
    assert (
        client.create_job("u1", idempotency_key="va-8", deadline_seconds=-1)["status"]
        == 422
    )


def test_api_rejects_bad_event_type(client):
    r = client.send_event("va-nonexistent", "e1", "hack")

    assert r["status"] == 422, r


def test_api_rejects_invalid_approval_payload(client):
    r = client.send_event("va-nonexistent", "e2", "approval", {"approval_id": "a"})

    assert r["status"] == 422, r

    r = client.send_event(
        "va-nonexistent", "e3", "approval", {"approval_id": "a", "decision": "maybe"}
    )

    assert r["status"] == 422, r
