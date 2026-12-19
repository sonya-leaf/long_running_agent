import json
from unittest.mock import Mock

import pytest

from experiments import report_gen as report
from experiments.run_events import _latency_block, _server_latencies
from experiments.run_real_llm import call_statistics
from experiments.validate_results import (
    read_csv,
    validate_controls,
    validate_events,
    validate_failures,
    validate_live_steps,
    validate_real_model,
    validate_snapshots,
)


def test_lost_ack_with_duplicate_publication_is_detected():
    data = report.load_results("failures")

    data["S4_lost_ack"]["publications"] = 2

    with pytest.raises(ValueError, match="S4 publication count"):
        validate_failures(data)


@pytest.mark.parametrize("attempt", [1, 2])
def test_repeated_completed_step_is_detected(attempt):
    data = report.load_results("failures")

    data["S8_final"]["attempts"]["plan_search"].append(attempt)

    with pytest.raises(ValueError, match="S8 repeated steps"):
        validate_failures(data)


def test_slow_worker_start_is_independent_of_remaining_work():
    data = report.load_results("failures")

    timing = data["S5_restart_between_steps"]["recovery"]

    timing["kill_to_ready_s"] = timing["ready_to_complete_s"] + 5
    timing["complete_s_from_kill"] = (
        timing["kill_to_ready_s"] + timing["ready_to_complete_s"] + 0.01
    )
    validate_failures(data)
    timing["complete_s_from_kill"] += 1

    with pytest.raises(ValueError, match="S5 recovery timeline"):
        validate_failures(data)


def test_terminal_mutation_is_detected():
    data = report.load_results("events")

    data["event_metrics"]["terminal_mutations"] = 1

    with pytest.raises(ValueError, match="terminal_mutations"):
        validate_events(data)


def test_reference_must_match_the_approved_draft():
    data = report.load_results("real_llm")

    text = (report.MEASUREMENTS / data["report_path"]).read_text()

    with pytest.raises(ValueError, match="differs from approved draft"):
        validate_real_model(data, text + "Edited after approval")


def test_reference_cannot_be_published_twice():
    data = report.load_results("real_llm")

    text = (report.MEASUREMENTS / data["report_path"]).read_text()
    data["publications"] = 2

    with pytest.raises(ValueError, match="Duplicate live publication"):
        validate_real_model(data, text)


def test_live_review_rejects_mismatched_workflow_result():
    data = report.load_results("real_llm")

    text = (report.MEASUREMENTS / data["report_path"]).read_text(encoding="utf-8")
    data["evidence"]["workflow_result"] = "FAILED"

    with pytest.raises(ValueError, match="Temporal result mismatch"):
        validate_real_model(data, text)


def test_live_review_rejects_substituted_source():
    data = report.load_results("real_llm")

    text = (report.MEASUREMENTS / data["report_path"]).read_text(encoding="utf-8")

    for paper in data["search"]["assessments"]:
        paper["source_url"] = "https://example.com/unverified"

    with pytest.raises(ValueError, match="unverified live reference"):
        validate_real_model(data, text)


def test_live_attempts_require_a_single_successful_publication():
    steps = [
        {"step": name, "attempt": 1, "duration_s": 0.1, "outcome": "completed"}
        for name in (
            "plan_search",
            "search",
            "review_papers",
            "search",
            "review_papers",
            "outline_summary",
            "summarize_papers",
            "save_report",
            "publish",
        )
    ]

    steps.insert(-1, {**steps[-1], "outcome": "failed"})
    steps[-1]["attempt"] = 2
    validate_live_steps(steps, 1)

    with pytest.raises(ValueError, match="Incomplete live step history"):
        validate_live_steps(steps[:-1], 1)

    steps[-2]["outcome"] = "completed"

    with pytest.raises(ValueError, match="Invalid live step history"):
        validate_live_steps(steps, 1)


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


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("running", "5", "global cap"),
        ("running_per_user", '{"alice":3}', "tenant cap"),
        ("active", "5", "admission accounting"),
        ("admitted", "999", "decisions inconsistent"),
        ("oldest_queued_age", "-1", "invalid queue age"),
        ("t", "nan", "out of order"),
    ],
)
def test_raw_snapshot_overrides_claim_of_zero_violations(field, value, message):
    run = report.load_results("rejection")["rejection"]

    samples = read_csv(run["snapshot_file"])

    samples[1][field] = value

    with pytest.raises(ValueError, match=message):
        validate_snapshots(run, samples)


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


@pytest.mark.parametrize(
    ("status", "field", "value", "message"),
    [
        ("REJECTED", "publications", "1", "unexpected job outcome"),
        ("REJECTED", "admission_status", "202", "unexpected job outcome"),
        ("SUCCEEDED", "attempts", "0", "invalid successful execution"),
        ("SUCCEEDED", "work_s", "35", "work totals"),
        ("SUCCEEDED", "planned_s", "999", "arrival mismatch"),
        ("SUCCEEDED", "answered_s", "-1", "admission timing"),
        ("SUCCEEDED", "http_attempts", "0", "admission timing"),
        ("SUCCEEDED", "http_attempts", "9", "admission summary"),
        ("SUCCEEDED", "publications", "0", "invalid successful execution"),
    ],
)
def test_load_evidence_is_recomputed(status, field, value, message):
    from experiments.run_load import gen_reject_workload
    from experiments.validate_results import validate_job_rows

    run = report.load_results("rejection")["rejection"]

    jobs = read_csv(run["jobs_file"])

    next(job for job in jobs if job["status"] == status)[field] = value

    with pytest.raises(ValueError, match=message):
        validate_job_rows(run, jobs, gen_reject_workload(1))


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


def test_overload_pairs_keep_the_measured_stream_and_limits(tmp_path, monkeypatch):
    from experiments import run_load

    for scenario in ("contention", "sustained", "sustained_fairness"):
        recorded = report.load_results(scenario)[scenario]
        calls = []

        def capture(policy, seed, workload, **options):
            entry = recorded[policy]

            assert options["mc"] == entry["max_concurrency"]
            assert options["mpu"] == entry["max_per_user"]
            assert options["ql"] == entry["queue_limit"]
            assert options["name"] == f"{scenario}_{policy}"
            assert options["output_dir"] == tmp_path
            assert options["capture_overload_share"] == scenario.startswith("sustained")

            calls.append((policy, seed, workload))

            return dict(entry)

        monkeypatch.setattr(run_load, "run_once", capture)

        assert run_load.run_overload_pair(scenario, 1, tmp_path) == recorded
        assert [c[0] for c in calls] == ["fifo", "fair"]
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


def test_draft_change_during_worker_outage_is_detected():
    data = report.load_results("failures")

    data["S5_restart_between_steps"]["offline_sha256"] = "0" * 64

    with pytest.raises(ValueError, match="S5 draft"):
        validate_failures(data)


def test_claim_of_completed_attempt_after_worker_kill_is_detected():
    data = report.load_results("failures")

    steps = data["S6_final"]["finished_steps"]

    steps.append({**steps[-1], "step": "plan_search", "attempt": 1})

    with pytest.raises(ValueError, match="S6 interrupted"):
        validate_failures(data)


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


def test_cancelled_job_cannot_keep_running():
    data = report.load_results("events")
    after = [t + 1 for t in data["cancel_receipt_latency"]["all"]]

    data["cancel_to_last_activity_latency"] = _latency_block(
        after, "receipt_to_last_activity"
    )

    with pytest.raises(ValueError, match="Worker still active"):
        validate_events(data)


def test_late_requests_do_not_prove_a_race():
    data = report.load_results("events")
    times = data["E8_literal_three_way_race"]["timestamps_since_race"]

    times["cancel_at"] = times["terminal_transition_at"] + 1

    with pytest.raises(ValueError, match="E8 first decision race"):
        validate_events(data)


def test_worker_trace_is_required_for_cancellation():
    data = report.load_results("events")

    del data["cancel_to_last_activity_latency"]

    with pytest.raises(ValueError, match="Missing cancel_to_last_activity_latency"):
        validate_events(data)


@pytest.mark.parametrize("field", ["workflow_result", "finished_steps"])
def test_missing_live_workflow_evidence_is_detected(field):
    data = report.load_results("real_llm")
    text = (report.MEASUREMENTS / data["report_path"]).read_text(encoding="utf-8")

    del data["evidence"][field]

    with pytest.raises(
        ValueError, match="Temporal result mismatch|Incomplete live step history"
    ):
        validate_real_model(data, text)


@pytest.mark.parametrize(
    ("case", "setting", "value"),
    [("S6", "job_class", "short"), ("S8", "boundary_delay_seconds", 0)],
)
def test_recovery_comparisons_require_matched_controls(case, setting, value):
    data = report.load_results("controls")

    data[case][setting] = value

    with pytest.raises(ValueError, match=f"{case} unmatched recovery control"):
        validate_controls(data)


def test_latency_distributions_must_match_each_job():
    data = report.load_results("events")

    data["cancellation_samples"][0]["received_at"] -= 1

    with pytest.raises(ValueError, match="Inconsistent cancellation timestamps"):
        validate_events(data)
