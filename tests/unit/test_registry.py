import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict

import pytest

from src.agent import PermanentError
from src.agent.publication import ReportStore
from src.models import REJECTED_STATE, TERMINAL_STATES, JobSpec, JobState
from src.storage.registry import JobRegistry, count_publications


def test_concurrent_publication_across_connections_and_restart(tmp_path):
    path = tmp_path / "registry.db"
    barrier = threading.Barrier(2, timeout=5)

    def publish(store, timestamp):
        barrier.wait()

        return store.publish("job", "approved report", timestamp)

    with closing(JobRegistry(path)) as first, closing(JobRegistry(path)) as second:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(publish, [first, second], [1.0, 2.0]))

    assert sorted(result["duplicate"] for result in results) == [False, True]
    assert results[0]["created_at"] == results[1]["created_at"]

    with closing(JobRegistry(path)) as reopened:
        with pytest.raises(PermanentError, match="another report"):
            reopened.publish("job", "changed report", 3.0)

        assert reopened.get_publication("job") == "approved report"

    assert count_publications(path, "job") == 1


def test_failed_report_replace_preserves_previous_file(tmp_path, monkeypatch):
    store = ReportStore(tmp_path)

    store.save("job", "old draft\n")

    def fail(*args):
        raise OSError("write failed")

    monkeypatch.setattr(type(tmp_path), "replace", fail)

    with pytest.raises(OSError, match="write failed"):
        store.save("job", "new draft")

    (report,) = tmp_path.iterdir()

    assert report.read_bytes() == b"old draft\n"


def test_confirmed_redelivery_has_one_identity_and_two_attempts(tmp_path):
    reg = JobRegistry(tmp_path / "r.db")
    event = ("E1", "job1", "approval", {"a": 1}, "2026-01-01T00:00:00+00:00")

    _, first, _, _ = reg.register_event(*event)

    reg.update_delivery_outcome(first, "approved")

    status, second, previous, _ = reg.register_event(*event)

    assert (status, previous) == ("redelivery", "approved")
    assert first != second

    (identity,) = reg.get_events("job1")

    assert identity["delivery_count"] == 2
    assert identity["outcome"] == "approved"

    deliveries = reg.get_event_deliveries("job1")

    assert [row["outcome"] for row in deliveries] == ["approved", "deduplicated"]
    assert reg.count_redeliveries() == 1

    reg.close()


def test_register_event_atomic_conflict_and_dedup(tmp_path):
    reg = JobRegistry(tmp_path / "r.db")
    iso = "2026-01-01T00:00:00+00:00"

    status, d1, prev, _ = reg.register_event("E1", "job1", "approval", {"a": 1}, iso)

    assert status == "new" and d1 is not None and prev is None

    status, d2, prev, _ = reg.register_event("E1", "job1", "approval", {"a": 1}, iso)

    assert status == "redelivery" and d2 != d1 and prev == "delivering"

    status, did, prev, _ = reg.register_event("E1", "job2", "approval", {"a": 1}, iso)

    assert status == "conflict_cross_job" and did is None

    status, did, prev, _ = reg.register_event("E1", "job1", "approval", {"a": 2}, iso)

    assert status == "conflict_envelope_mismatch" and did is None

    status, did, prev, _ = reg.register_event("E1", "job1", "cancel", {}, iso)

    assert status == "conflict_envelope_mismatch" and did is None

    ev = reg.get_events("job1")

    assert len([e for e in ev if e["event_id"] == "E1"]) == 1
    assert [e for e in ev if e["event_id"] == "E1"][0]["delivery_count"] == 2
    assert (
        len([r for r in reg.get_event_deliveries("job1") if r["event_id"] == "E1"]) == 2
    )


def test_register_event_atomic_concurrent_same_event_id(tmp_path):
    reg = JobRegistry(tmp_path / "r.db")
    iso = "2026-01-01T00:00:00+00:00"
    results = []

    def worker(i):
        results.append(reg.register_event("CE", f"job-{i}", "approval", {"a": 1}, iso))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(12)]

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    statuses = [r[0] for r in results]

    assert statuses.count("new") == 1, statuses
    assert statuses.count("conflict_cross_job") == len(statuses) - 1
    assert len(reg.get_events("job-0")) + sum(1 for r in results if r[0] != "new") >= 1

    deliveries = reg.get_event_deliveries()

    assert len([d for d in deliveries if d["event_id"] == "CE"]) == 1, deliveries


def test_register_event_awaiting_approval_canonical_on_redelivery(tmp_path):
    reg = JobRegistry(tmp_path / "r.db")
    iso = "2026-01-01T00:00:00+00:00"

    st, d1, prev, aa = reg.register_event(
        "PA", "job1", "approval", {"a": 1}, iso, awaiting_approval=False
    )

    assert st == "new" and aa is False

    st, d2, prev, aa = reg.register_event(
        "PA", "job1", "approval", {"a": 1}, iso, awaiting_approval=True
    )

    assert st == "redelivery" and d2 != d1 and prev == "delivering"
    assert aa is False, "canonical awaiting_approval must be preserved, not recomputed"

    for d in [x for x in reg.get_event_deliveries("job1") if x["event_id"] == "PA"]:
        assert d["awaiting_approval"] == 0, d

    ev = [e for e in reg.get_events("job1") if e["event_id"] == "PA"][0]

    assert ev["awaiting_approval"] == 0, ev


@pytest.mark.parametrize("final", [*sorted(TERMINAL_STATES), REJECTED_STATE])
def test_projection_cannot_reopen(tmp_path, final):
    registry = JobRegistry(tmp_path / "jobs.db")

    registry.create_or_get("key", asdict(JobSpec("id", "alice")))

    assert registry.update_status("id", final, completed_iso="done")
    assert not registry.update_status("id", JobState.RUNNING, started_iso="late")
    assert not registry.update_status("id", JobState.FAILED, error="late")

    row = registry.get("id")

    assert (row["status"], row["started_iso"], row["completed_iso"]) == (
        final,
        None,
        "done",
    )

    registry.close()


def test_first_start_survives_retry_and_resume(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")

    registry.create_or_get("key", asdict(JobSpec("id", "alice")))
    registry.update_status("id", JobState.RUNNING, started_iso="first")
    registry.update_status("id", JobState.WAITING_EVENT)
    registry.update_status("id", JobState.RUNNING, started_iso="later")

    assert registry.get("id")["started_iso"] == "first"

    registry.close()


def test_confirmed_duplicate_never_reenters_outbox(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")
    args = ("e", "job", "test_event", {}, "")

    _, delivery, _, _ = registry.register_event(*args)

    registry.update_delivery_outcome(delivery, "logged")
    registry.register_event(*args)

    assert not registry.pending_deliveries()
    assert registry.get_events("job")[0]["outcome"] == "logged"

    registry.close()


def test_report_replacement_is_idempotent(tmp_path):
    store = ReportStore(tmp_path)

    for _ in range(2):
        store.save("job", "Résumé")

    assert list(tmp_path.iterdir()) == [tmp_path / "job.md"]
    assert (tmp_path / "job.md").read_text() == "Résumé"


def test_recent_activity_is_scoped_to_one_job_and_omits_payloads(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")

    for number in range(25):
        for job in ("a", "b"):
            registry.register_event(
                f"{job}-{number}", job, "test_event", {"text": "private"}, ""
            )

    summary = registry.activity_summary("a", limit=20)

    assert summary["has_earlier"]

    rows = summary["deliveries"]

    assert [row["event_id"] for row in rows] == [f"a-{n}" for n in range(24, 4, -1)]
    assert all("payload" not in row for row in rows)
    assert not registry.activity_summary("b", limit=25)["has_earlier"]

    registry.close()


def test_waiting_snapshot_is_atomic_and_immutable_after_completion(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")

    registry.create_or_get("key", asdict(JobSpec("id", "alice")))

    details = {"job_id": "id", "state": "WAITING_EVENT", "pending_approval_id": "a1"}

    with pytest.raises(ValueError, match="identity"):
        registry.update_status("id", "RUNNING", details=details)

    assert registry.get("id")["status"] == "QUEUED"

    registry.update_status("id", "WAITING_EVENT", details=details, draft="draft")
    registry.close()

    registry = JobRegistry(tmp_path / "jobs.db")

    assert registry.job_view("id") == {"details": details, "draft": "draft"}

    registry.update_status("id", "RUNNING")

    assert registry.job_view("id") is None

    final = {"job_id": "id", "state": "SUCCEEDED"}

    registry.update_status("id", "SUCCEEDED", details=final)

    assert not registry.update_status(
        "id", "WAITING_EVENT", details=details, draft="stale"
    )
    assert registry.job_view("id") == {"details": final, "draft": None}

    registry.close()


def test_job_history_records_failed_and_successful_retries(tmp_path):
    registry = JobRegistry(tmp_path / "jobs.db")

    registry.create_or_get("key", asdict(JobSpec("id", "alice")))
    registry.record_work("id", 1.25, step="publish", attempt=1, outcome="failed")
    registry.record_work("id", 0.75, step="publish", attempt=2)

    summary = registry.activity_summary("id", limit=1)

    assert summary["has_earlier_steps"]
    assert summary["work_seconds"] == 2
    assert summary["finished_attempts"] == 2
    assert summary["steps"][0]["attempt"] == 2
    assert registry.activity_summary("id", 2)["steps"][1]["outcome"] == "failed"

    registry.close()
