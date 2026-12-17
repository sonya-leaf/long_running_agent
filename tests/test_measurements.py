"""Regression tests for the offline acceptance checks."""

import pytest

from experiments import report_gen as report
from experiments.run_real_llm import call_statistics
from experiments.validate_results import (
    read_csv,
    validate_events,
    validate_failures,
    validate_snapshots,
)


def test_lost_ack_with_duplicate_publication_is_detected():
    data = report.load_results("failures")
    data["S4_lost_ack"]["publications"] = 2
    with pytest.raises(ValueError, match="S4 publication count"):
        validate_failures(data)


def test_repeated_completed_step_is_detected():
    data = report.load_results("failures")
    data["S8_final"]["attempts"]["plan_search"].append(2)
    with pytest.raises(ValueError, match="S8 repeated steps"):
        validate_failures(data)


def test_terminal_mutation_is_detected():
    data = report.load_results("events")
    data["event_metrics"]["terminal_mutations"] = 1
    with pytest.raises(ValueError, match="terminal_mutations"):
        validate_events(data)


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
    ],
)
def test_raw_snapshot_overrides_claim_of_zero_violations(field, value, message):
    run = report.load_results("rejection")["rejection"]
    samples = read_csv(run["snapshot_file"])
    samples[1][field] = value
    with pytest.raises(ValueError, match=message):
        validate_snapshots(run, samples)


def test_recovery_reader_observes_physical_attempts(tmp_path, monkeypatch):
    from experiments import run_failures
    from src import metrics

    monkeypatch.setattr(run_failures, "DATA", tmp_path)
    monkeypatch.setattr(metrics, "LOG_FILE", tmp_path / "correlated.log")
    metrics.correlate("j", "search", 1, "", "start")
    metrics.correlate("other", "search", 1, "", "start")
    metrics.correlate("j", "search", 2, "", "start")
    assert run_failures._step_attempts("j") == {"search": [1, 2]}
