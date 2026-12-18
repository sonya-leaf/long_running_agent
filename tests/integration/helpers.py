import time
import uuid

import pytest

from src.models import CLOSED_STATES


def wait_for_state(client, jid, wanted, timeout=120):
    dl = time.monotonic() + timeout
    while time.monotonic() < dl:
        s = client.get_job(jid)["body"]
        if s["state"] in wanted:
            return s
        if s["state"] in CLOSED_STATES:
            pytest.fail(f"{jid} reached {s['state']} while waiting for {wanted}")
        time.sleep(0.2)
    raise TimeoutError(f"{jid} not in {wanted}")


def fill_slots(client, n):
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


def drain_active(client, timeout=240):
    """Approve every job currently waiting for approval and wait until the
    scheduler's active (non-terminal) workload drains to zero. Used to clean up
    residue left by queue-limit tests so later tests start from a clean scheduler."""
    dl = time.monotonic() + timeout
    while time.monotonic() < dl:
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


def open_registry():
    """Open the live registry (SQLite under HARNESS_DATA_DIR, set by the suite) so
    tests can verify the dedup table / delivery log directly."""
    from src.config import REGISTRY_DB
    from src.storage.registry import JobRegistry

    return JobRegistry(REGISTRY_DB)
