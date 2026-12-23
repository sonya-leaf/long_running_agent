import math

from experiments.report_gen import summarize_attempts
from src import metrics


def test_metrics_compute():
    jobs = [
        {
            "tenant_id": "a",
            "job_class": "short",
            "created_iso": "2026-01-01T00:00:00+00:00",
            "started_iso": "2026-01-01T00:00:01+00:00",
            "completed_iso": "2026-01-01T00:00:02+00:00",
            "status": "SUCCEEDED",
        },
        {
            "tenant_id": "b",
            "job_class": "short",
            "created_iso": "2026-01-01T00:00:00+00:00",
            "started_iso": "2026-01-01T00:00:03+00:00",
            "completed_iso": "2026-01-01T00:00:05+00:00",
            "status": "SUCCEEDED",
        },
        {
            "tenant_id": "a",
            "job_class": "long",
            "created_iso": "2026-01-01T00:00:00+00:00",
            "started_iso": "",
            "completed_iso": "",
            "status": "REJECTED",
        },
    ]

    m = metrics.compute_metrics(jobs)

    assert m["overall"]["n"] == 3
    assert m["overall"]["succeeded"] == 2
    assert m["overall"]["rejected"] == 1
    assert m["by_group"]["a:short"]["wait_p50"] == 1.0
    assert math.isclose(m["completed_job_share_by_user"]["a"], 0.5, rel_tol=1e-6)
    assert math.isclose(m["completed_job_share_by_user"]["b"], 0.5, rel_tol=1e-6)

    work = {"a": {"work_seconds": 2.0}, "b": {"work_seconds": 8.0}}

    m2 = metrics.compute_metrics(jobs, work_by_user=work)

    assert math.isclose(m2["processed_work_share_by_user"]["a"], 0.2, rel_tol=1e-6)
    assert math.isclose(m2["processed_work_share_by_user"]["b"], 0.8, rel_tol=1e-6)
    assert sum(m2["processed_work_share_by_user"].values()) == 1.0


def test_percentile():
    assert metrics.pct([1, 2, 3, 4], 0.5) == 2.5
    assert metrics.pct([], 0.5) is None


def test_follow_up_search_is_new_work_and_only_second_attempt_is_extra():
    attempts = {"search": [1, 1, 2], "review_papers": [1, 1]}

    summary = summarize_attempts(attempts)

    assert summary == {
        "physical_calls": 5,
        "logical_steps": 4,
        "extra_calls": 1,
        "repeated_steps": {"search": 3},
    }


def test_event_metrics_split_redeliveries_and_dedup():
    em = metrics.event_metrics(
        [
            {"outcome": "approved"},
            {"outcome": "deduplicated"},
        ],
        redeliveries=1,
        terminal_mutations=0,
    )

    assert em["redeliveries"] == 1
    assert em["deduplicated_events"] == 1
    assert em["duplicate"] == 1
    assert em["total"] == 2

    em2 = metrics.event_metrics(
        [{"outcome": "ignored_terminal"}, {"outcome": "ignored_terminal"}],
        redeliveries=2,
        terminal_mutations=0,
    )

    assert em2["deduplicated_events"] == 0
    assert em2["terminal_events"] == 2
    assert em2["redeliveries"] == 2
