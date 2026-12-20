import json
from unittest.mock import Mock

import pytest

from experiments.run_events import _server_latencies
from experiments.run_real_llm import call_statistics


def test_authentication_is_checked_per_call(tmp_path):
    stats = tmp_path / "responses.jsonl"

    stats.write_text(
        '{"provider":"deepseek","authenticated":true}\n'
        '{"provider":"deepseek","authenticated":false}\n'
    )

    with pytest.raises(RuntimeError, match="authenticated"):
        call_statistics(stats)


def test_token_usage_is_aggregated(tmp_path):
    stats = tmp_path / "responses.jsonl"

    stats.write_text(
        '{"provider":"deepseek","authenticated":true,"prompt_tokens":12,'
        '"completion_tokens":9,"latency":0.1}\n' * 2
    )

    result = call_statistics(stats)

    assert result["total_tokens"] == 42
    assert result["calls"] == 2
    assert result["latency_seconds"] == 0.2


def test_recovery_reader_observes_physical_attempts(tmp_path, monkeypatch):
    from experiments.scenarios import ActivityLog
    from src import metrics

    monkeypatch.setattr(metrics, "LOG_FILE", tmp_path / "correlated.log")
    metrics.correlate("j", "search", 1, "", "start")
    metrics.correlate("other", "search", 1, "", "start")
    metrics.correlate("j", "search", 2, "", "start")

    log = ActivityLog(metrics.LOG_FILE)

    assert log.attempts("j") == {"search": [1, 2]}
    assert log.wait_for_step("j", 0) == "search"


def test_restart_waits_for_draft_commit_and_scheduler_release(monkeypatch):
    from experiments import scenarios

    monkeypatch.setattr(scenarios.time, "sleep", lambda _: None)

    run = Mock(spec=scenarios.ScenarioRun)

    run.registry = Mock()
    run.client = Mock()
    run.registry.get.side_effect = [
        {"status": "RUNNING"},
        {"status": "WAITING_EVENT"},
        {"status": "WAITING_EVENT"},
    ]
    run.client.load.side_effect = [
        {"waiting_total": 0, "running_total": 1},
        {"waiting_total": 1, "running_total": 0},
    ]
    status = scenarios.ScenarioRun.wait_for_approval_release(run, "job")

    assert status is run.wait.return_value
    assert run.registry.get.call_count == 3
    assert run.client.load.call_count == 2


def test_arrivals_continue_before_the_first_http_response():
    import threading
    import time

    from experiments.run_load import submit_stream

    second_sent = threading.Event()

    class Client:
        def create_job(self, idempotency_key, **kwargs):
            if idempotency_key.endswith("first"):
                assert second_sent.wait(3)
            else:
                second_sent.set()

            return {"status": 202}

    workload = [(0, "alice", "long", "first"), (0.01, "bob", "short", "second")]
    start = time.monotonic()

    result = submit_stream(
        Client(), workload, "fair", 1, start, start + 5, threading.Event()
    )

    assert list(result) == ["fair-1-first", "fair-1-second"]


def test_interrupted_batch_preserves_published_files(tmp_path, monkeypatch):
    from experiments import run_load

    def fail(_scenario, _seeds, _policies, staging):
        (staging / "jobs.csv").write_text("partial")

        raise TimeoutError

    original = tmp_path / "jobs.csv"

    original.write_text("published")
    monkeypatch.setattr(run_load, "run_batch", fail)
    monkeypatch.setattr(run_load.sys, "argv", ["load", "--output-dir", str(tmp_path)])

    with pytest.raises(TimeoutError):
        run_load.main()

    assert original.read_text() == "published"
    assert list(tmp_path.iterdir()) == [original]


@pytest.mark.parametrize(
    ("scenario", "limits"),
    [
        ("contention", (2, 1, 200)),
        ("sustained", (4, 2, 200)),
        ("sustained_fairness", (4, 2, 200)),
    ],
)
def test_overload_pair_uses_same_stream_and_limits(
    tmp_path, monkeypatch, scenario, limits
):
    from experiments import run_load

    calls = []

    def capture(policy, seed, workload, **options):
        assert (options["mc"], options["mpu"], options["ql"]) == limits
        assert options["name"] == f"{scenario}_{policy}"
        assert options["output_dir"] == tmp_path
        assert options["capture_overload_share"] == scenario.startswith("sustained")

        calls.append((policy, seed, workload))

        shares = {"alice": 0.4, "bob": 0.3, "carol": 0.3}

        return {
            "completed_job_share_by_user": shares,
            "processed_work_share_by_user": shares,
            "during_overload_work_share_by_user": shares,
        }

    monkeypatch.setattr(run_load, "run_once", capture)
    run_load.run_overload_pair(scenario, 1, tmp_path)

    assert [call[0] for call in calls] == ["fifo", "fair"]
    assert calls[0][1:] == calls[1][1:]


def test_single_policy_run_defaults_to_private_output(tmp_path, monkeypatch):
    from experiments import run_load

    def record(scenario, seeds, policies, staging):
        assert (scenario, seeds, policies) == ("load", [7], ["fair"])

        (staging / "complete").touch()

    monkeypatch.setattr(run_load, "DATA", tmp_path)
    monkeypatch.setattr(run_load, "run_batch", record)
    monkeypatch.setattr(
        run_load.sys, "argv", ["load", "--policy", "fair", "--seeds", "7"]
    )
    run_load.main()

    assert (tmp_path / "manual" / "complete").exists()


@pytest.mark.parametrize("before", ["RUNNING", "WAITING_EVENT"])
def test_worker_stop_is_independent_of_status_persistence(tmp_path, before):
    delivery = {"job_id": "job", "received_iso": "1970-01-01T00:00:02+00:00"}
    context = {
        "tenant_id": "clat",
        "job_id": "job",
        "run_id": "run",
        "activity_id": "a",
        "attempt": 1,
    }
    records = [
        dict(context, kind="activity", t=1),
        dict(context, kind="activity_finished", t=2.25),
        dict(
            context,
            kind="state_transition",
            state_before=before,
            state_after="CANCELLED",
            t=3,
        ),
    ]
    log = tmp_path / "structured.log"

    log.write_text("\n".join(map(json.dumps, records)))
    latencies = _server_latencies(tmp_path, [delivery])

    assert latencies["cancel_to_last_activity_latency"]["all"] == [0.25]
    assert latencies["cancel_receipt_latency"]["all"] == [1]

    log.write_text(json.dumps(records[0]))

    with pytest.raises(RuntimeError, match="Incomplete activity trace"):
        _server_latencies(tmp_path, [delivery])
