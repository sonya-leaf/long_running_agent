"""Recompute published measurements and check the harness acceptance criteria."""

import csv
import hashlib
import json
from collections import Counter
from datetime import datetime
from math import isclose, isfinite

from src.metrics import compute_metrics, pct, summarize_attempts

from . import report_gen as report
from . import run_load

SUCCESS = "SUCCEEDED"


def check(ok: object, message: str) -> None:
    if not ok:
        raise ValueError(message)


def validate_failures(data: dict) -> None:
    suffixes = (
        "baseline_no_failure",
        "transient_retry_success",
        "transient_exhausted",
        "permanent",
        "lost_ack",
        "final",
        "final",
        "max_steps_exhausted",
        "final",
        "config_snapshot_replay",
    )
    jobs = [data[f"S{i}_{suffix}"] for i, suffix in enumerate(suffixes)]
    for i, job in enumerate(jobs):
        success = i in (0, 1, 4, 5, 6, 8)
        check(job["state"] == (SUCCESS if success else "FAILED"), f"S{i} outcome")
        check(job["publications"] == int(success), f"S{i} publication count")
        check(
            job["completion_seconds"] > 0 and job["attempts"],
            f"S{i} timing and attempts",
        )
        if not success:
            check(job["error"].strip(), f"S{i} failure explanation")
    check(
        all(v == [1] for v in jobs[0]["attempts"].values()), "S0 baseline repeated work"
    )
    for i in (1, 4):
        check(jobs[i]["attempts"]["publish"] == [1, 2], f"S{i} publication retry")
    cap = jobs[2]["max_attempts_configured"]
    check(
        cap > 1
        and jobs[2]["attempts"]["search"] == list(range(1, cap + 1))
        and "exhausted" in jobs[2]["error"],
        "S2 retry limit",
    )
    check(
        jobs[3]["attempts"]["review_papers"] == [1] and "permanent" in jobs[3]["error"],
        "S3 permanent error",
    )
    check(
        jobs[7]["steps_executed"] == jobs[7]["max_steps_configured"]
        and "max steps exceeded" in jobs[7]["error"],
        "S7 step limit",
    )
    check(
        jobs[9]["creation_cap"] != jobs[9]["restart_max_steps_env"]
        and jobs[9]["honored_creation_config"],
        "S9 changed configuration",
    )

    for i, case in (
        (5, "restart_between_steps"),
        (6, "restart_during_call"),
        (8, "recovery_between_steps"),
    ):
        run = data[f"S{i}_{case}"]
        timing = run["recovery"]
        for key in (
            "kill_to_ready_s",
            "ready_to_first_activity_s",
            "ready_to_waiting_s",
        ):
            check(
                0 <= timing[key] <= timing["ready_to_complete_s"], f"S{i} invalid {key}"
            )
        summary = summarize_attempts(jobs[i]["attempts"])
        expected = {"plan_search": 2} if i == 6 else {}
        check(summary["repeated_steps"] == expected, f"S{i} repeated steps")
        check(
            run["recovery_summary"]["extra_calls"] == summary["extra_calls"],
            f"S{i} extra calls",
        )
    outage = data["S5_restart_between_steps"]
    check(
        outage["snapshot_during_outage"]
        and outage["approval_preserved"]
        and len(outage["draft_sha256"]) == 64
        and outage["draft_sha256"]
        == outage["offline_sha256"]
        == outage["published_sha256"],
        "S5 draft or approval identity changed",
    )
    for i, job in enumerate(jobs):
        started = Counter(
            (name, attempt)
            for name, attempts in job["attempts"].items()
            for attempt in attempts
        )
        finished = Counter((s["step"], s["attempt"]) for s in job["finished_steps"])
        check(
            finished <= started
            and all(
                isfinite(s["duration_s"])
                and s["duration_s"] >= 0
                and s["outcome"] in ("failed", "completed")
                for s in job["finished_steps"]
            ),
            f"S{i} invalid finished step",
        )
        if i not in (6, 9):
            check(finished == started, f"S{i} missing finished steps")
        if i == 6:
            check(
                started - finished == Counter({("plan_search", 1): 1}),
                "S6 interrupted attempt",
            )
        if job["state"] == SUCCESS:
            published = [
                s
                for s in job["finished_steps"]
                if s["step"] == "publish" and s["outcome"] == "completed"
            ]
            check(len(published) == 1, f"S{i} publication acknowledgment")
    between = data["S8_recovery_between_steps"]
    check(
        between["steps_paused_after"] == ["plan_search"]
        and between["first_activity_after_restart"] == "search"
        and between["auto_continued"]
        and not between["manual_signal_used"]
        and between["plan_search_not_rerun"]
        and between["search_ran_once"],
        "S8 automatic resumption",
    )


def validate_events(data: dict) -> None:
    for case, key, expected in (
        ("E1_approve_on_time", "terminal", SUCCESS),
        ("E2_no_approval_timeout", "state", "TIMED_OUT"),
        ("E3_duplicate_event", "state", SUCCESS),
        ("E4_approval_after_cancel", "after_approval", "CANCELLED"),
        ("E5_race", "state", SUCCESS),
        ("E6_restart_while_waiting", "final", SUCCESS),
        ("E7_race_with_barrier", "final_state", SUCCESS),
        ("E8_literal_three_way_race", "final_state", ("CANCELLED", "TIMED_OUT")),
    ):
        result = data[case]
        allowed = (expected,) if isinstance(expected, str) else expected
        check(result[key] in allowed, f"{case} outcome")
        check(
            result["publications"] == int(result[key] == SUCCESS),
            f"{case} publications",
        )
        if case[:2] in ("E5", "E7", "E8"):
            check(result["terminal_transitions"] == 1, f"{case} terminal transitions")
        if case[:2] in ("E7", "E8"):
            check(
                result["terminal_immutable"]
                and result[key] == result["state_after_late_mutation_attempts"],
                f"{case} terminal mutation",
            )
    dup = data["E3_duplicate_event"]
    check(
        dup["approvals_recorded"] == dup["dedup_table_rows_for_event"] == 1
        and dup["delivery_log_rows_for_event"] == 2
        and dup["attempt_numbers"] == [1, 2]
        and dup["duplicate_api_outcome"] == "deduplicated",
        "E3 delivery deduplication",
    )
    check(data["E4_approval_after_cancel"]["before"] == "CANCELLED", "E4 late event")
    check(
        set(data["E5_race"]["barrier"]) == {"approval", "cancel", "publish_release"},
        "E5 barrier",
    )
    wait = data["E6_restart_while_waiting"]
    check(
        wait["state_after_restart"] == "WAITING_EVENT"
        and wait["deadline_preserved"]
        and wait["correlation_preserved"],
        "E6 lost wait state",
    )
    publish = data["E7_race_with_barrier"]
    times = publish["timestamps_since_race"]
    check(
        publish["pre_race_state"] == "RUNNING"
        and publish["step_completion_during_race"]
        and publish["deadline_elapsed_during_race"]
        and 0 <= times["deadline_at"] <= times["terminal_transition_at"],
        "E7 deadline during publication",
    )
    race = data["E8_literal_three_way_race"]
    check(
        race["pre_race_awaiting_no_decision"] and race["concurrent_requests"],
        "E8 first decision race",
    )
    metrics = data["event_metrics"]
    check(sum(metrics["by_outcome"].values()) == metrics["total"], "Delivery count")
    check(
        metrics["redeliveries"] >= 1 and metrics["terminal_events"] >= 1,
        "Missing repeated/late events",
    )
    for key in ("invalid_transitions", "terminal_mutations"):
        check(metrics[key] == 0, f"Detected {key}")
    check(data["incomplete_deliveries"] == 0, "Undelivered events")
    for key in (
        "approval_receipt_latency",
        "cancel_receipt_latency",
        "event_to_terminal_latency",
        "cancel_to_stop_latency",
        "cancel_to_terminal_latency",
    ):
        block = data[key]
        samples = block["all"]
        check(len(samples) == block["n"] >= 30 and min(samples) >= 0, f"{key} samples")
        for field, p in (("p50", 0.5), ("p95", 0.95), ("max", 1.0)):
            # Observations and quantiles are rounded independently to milliseconds.
            check(
                isclose(block[field], pct(samples, p), abs_tol=0.00101),
                f"{key} {field}",
            )


def read_csv(filename: str) -> list[dict]:
    with (report.MEASUREMENTS / filename).open(newline="") as stream:
        return list(csv.DictReader(stream))


def validate_snapshots(run: dict, rows: list[dict]) -> None:
    name = run["snapshot_file"]
    check(
        len(rows) >= 4 and not run["concurrency_violations"],
        f"{name} missing or invalid samples",
    )
    previous = 0.0
    counters = (0, 0, 0)
    for line, row in enumerate(rows, start=2):
        where = f"{name} line {line}"
        queued, running, waiting, active = (
            int(row[k]) for k in ("queued", "running", "waiting", "active")
        )
        users = json.loads(row["running_per_user"])
        check(0 <= running <= run["max_concurrency"], f"{where} global cap")
        check(
            all(0 <= n <= run["max_per_user"] for n in users.values()),
            f"{where} tenant cap",
        )
        check(sum(users.values()) == running, f"{where} tenant counters")
        check(
            min(queued, waiting) >= 0
            and queued + running + waiting == active <= run["queue_limit"],
            f"{where} admission accounting",
        )
        current = tuple(int(row[k]) for k in ("admitted", "completed", "rejected"))
        admitted, completed, rejected = current
        check(
            admitted == completed + active
            and admitted + rejected <= run["overall"]["n"],
            f"{where} decisions inconsistent with active jobs",
        )
        check(
            all(a <= b for a, b in zip(counters, current)),
            f"{where} cumulative counts decreased",
        )
        counters = current
        timestamp = float(row["t"])
        age = float(row["oldest_queued_age"])
        check(isfinite(timestamp) and timestamp >= previous, f"{where} out of order")
        check(isfinite(age) and age >= 0, f"{where} invalid queue age")
        previous = timestamp
    check(
        all(int(row["active"]) == 0 for row in rows[-4:]), f"{name} queue did not drain"
    )
    check(
        int(rows[-1]["completed"]) == run["overall"]["completed"],
        f"{name} completed count",
    )
    check(
        int(rows[-1]["rejected"]) == run["rejected_api_429"], f"{name} rejected count"
    )
    for column, field in (
        ("queued", "max_queue_len"),
        ("oldest_queued_age", "max_oldest_queued_age"),
    ):
        check(max(float(r[column]) for r in rows) == run[field], f"{name} {field}")


def validate_phases(run: dict, rows: list[dict], workload: list) -> None:
    phase = run["phases"]
    start, end = workload[39][0], workload[-1][0]
    steady = max(int(r["queued"]) for r in rows if float(r["t"]) <= start)
    burst = max(int(r["queued"]) for r in rows if start < float(r["t"]) <= end)
    check(
        phase
        == {
            "burst_start_s": start,
            "burst_end_s": end,
            "steady_max_queue": steady,
            "burst_max_queue": burst,
            "queue_grew_during_burst": True,
            "recovery_drained": True,
            "drain_s": round(float(rows[-1]["t"]) - end, 2),
        }
        and steady < burst
        and phase["drain_s"] > 0,
        f"{run['snapshot_file']} load phases",
    )
    check(
        len(run["by_group"]) == 6
        and all(g["n_wait"] >= 20 for g in run["by_group"].values()),
        f"{run['jobs_file']} small groups",
    )


def validate_job_rows(run: dict, jobs: list[dict], workload: list) -> None:
    """Rebuild the producer trace and worker totals from individual jobs."""
    name = run["jobs_file"]
    expected = {
        f"{run['policy']}-{run['seed']}-{key}": (planned, user, cls)
        for planned, user, cls, key in workload
    }
    check(
        len(jobs) == len(expected)
        and {j["idempotency_key"] for j in jobs} == set(expected),
        f"{name} missing or duplicate jobs",
    )
    work = {}
    lag = []
    latency = []
    retries = 0
    for line, job in enumerate(jobs, 2):
        where = f"{name} line {line}"
        user = job["tenant_id"]
        planned = float(job["planned_s"])
        offered = float(job["offered_s"])
        check(
            (planned, user, job["job_class"]) == expected[job["idempotency_key"]]
            and isfinite(offered)
            and offered >= planned - 0.00001,
            f"{where} arrival mismatch",
        )
        lag.append(offered - planned)
        answered = float(job["answered_s"])
        requests = int(job["http_attempts"])
        check(
            isfinite(answered) and answered >= offered and requests >= 1,
            f"{where} admission timing",
        )
        latency.append(answered - offered)
        retries += requests - 1
        seconds = float(job["work_s"])
        attempts = int(job["attempts"])
        published = int(job["publications"])
        status = int(job["admission_status"])
        if job["status"] == SUCCESS:
            created, started, completed = (
                datetime.fromisoformat(job[k])
                for k in ("created_iso", "started_iso", "completed_iso")
            )
            check(created <= started <= completed, f"{where} inconsistent timestamps")
            check(
                status in (200, 202)
                and isfinite(seconds)
                and seconds > 0
                and attempts >= 7
                and published == 1,
                f"{where} invalid successful execution",
            )
            work[user] = work.get(user, 0) + seconds
        else:
            check(
                name == "jobs_rejection.csv"
                and job["status"] == "REJECTED"
                and not job["started_iso"]
                and status == 429
                and seconds == attempts == published == 0,
                f"{where} unexpected job outcome or side effect",
            )
    check(round(pct(lag, 0.95), 5) == run["offer_delay_p95"], f"{name} offer delay")
    check(
        round(pct(latency, 0.95), 5) == run["admission_latency_p95"]
        and retries == run["http_retries"]
        and run["max_in_flight"] == run_load.MAX_IN_FLIGHT,
        f"{name} admission summary",
    )
    check(
        {u: round(v, 3) for u, v in work.items()}
        == run["processed_work_seconds_by_user"],
        f"{name} work totals",
    )
    total = sum(work.values())
    check(
        {u: round(v / total, 3) for u, v in work.items()}
        == run["processed_work_share_by_user"],
        f"{name} work shares",
    )


def validate_load_run(run, name, policy, seed, workload, limits):
    check((run["policy"], run["seed"]) == (policy, seed), f"{name} policy/seed")
    check(
        (run["max_concurrency"], run["max_per_user"], run["queue_limit"]) == limits,
        f"{name} limits",
    )
    check(
        run["stream_sha256"]
        == hashlib.sha256(json.dumps(workload).encode()).hexdigest(),
        f"{name} different input stream",
    )
    check(
        run["jobs_file"] == f"jobs_{name}.csv"
        and run["snapshot_file"] == f"snapshots_{name}.csv",
        f"{name} unexpected source files",
    )
    jobs = read_csv(run["jobs_file"])
    validate_job_rows(run, jobs, workload)
    derived = compute_metrics(jobs)
    for field in ("overall", "by_group", "completed_job_share_by_user"):
        check(derived[field] == run[field], f"{name} stale {field}")
    check(
        run["overall"]["rejected"] == run["rejected_api_429"], f"{name} rejection count"
    )
    samples = read_csv(run["snapshot_file"])
    validate_snapshots(run, samples)
    if name == "rejection":
        check(
            0 < run["rejected_api_429"] < len(jobs),
            "Expected HTTP 429 and accepted jobs",
        )
        return
    work = run["processed_work_seconds_by_user"]
    check(sorted(work) == run["tenants"] == list(report.USERS), f"{name} tenants")
    if "_seed" in name:
        validate_phases(run, samples, workload)
    if name.startswith("sustained"):
        during = run["during_overload_work_share_by_user"]
        seconds = run["during_overload_work_seconds_by_user"]
        total = sum(seconds.values())
        check(
            run["during_overload_running_total"] == limits[0]
            and run["arrivals_monotonic"]
            and set(during) == set(seconds) == set(report.USERS)
            and any(
                int(row["running"]) == limits[0] and int(row["queued"]) > 0
                for row in samples
            )
            and all(0 < v <= work[u] + 0.001 for u, v in seconds.items())
            and during == {u: round(v / total, 3) for u, v in seconds.items()}
            and min(during.values()) > 0
            and isclose(sum(during.values()), 1, abs_tol=0.002),
            f"{name} progress at saturation",
        )


def validate_load():
    data = report.load_results("load")
    for policy in report.POLICIES:
        for seed in report.SEEDS:
            name = f"{policy}_seed{seed}"
            validate_load_run(
                data[name], name, policy, seed, run_load.gen_workload(seed), (4, 3, 400)
            )
        for case, generate, limits in (
            ("contention", run_load.gen_contention_workload, (2, 1, 200)),
            ("sustained", run_load.gen_sustained_workload, (4, 2, 200)),
            (
                "sustained_fairness",
                run_load.gen_sustained_imbalanced_workload,
                (4, 2, 200),
            ),
        ):
            run = report.load_results(case)[case][policy]
            validate_load_run(run, f"{case}_{policy}", policy, 1, generate(1), limits)
    rejected = report.load_results("rejection")["rejection"]
    validate_load_run(
        rejected, "rejection", "fifo", 1, run_load.gen_reject_workload(1), (4, 2, 4)
    )


def validate_real_model(data: dict, suffix: str = ""):
    check(data["state"] == SUCCESS and data["publication"], "Missing real publication")
    check(
        data["search"]["provider"] == "arxiv" and data["search"]["papers_reviewed"] > 0,
        "Missing live search",
    )
    check(
        data["report_path"] == f"example_summary{suffix}.md",
        "Real report must be portable",
    )
    example = (report.MEASUREMENTS / data["report_path"]).read_text()
    evidence = data["evidence"]
    check(
        all(
            evidence[k]
            for k in (
                "mock_difference",
                "authenticated_request",
                "real_output_confirmed",
            )
        )
        and example[:300] == data["report_preview"]
        and not example.startswith(evidence["mock_signature"]),
        "Invalid real-model report",
    )
    check(
        hashlib.sha256(example.encode()).hexdigest() == evidence["approved_sha256"],
        "Report differs from approved draft",
    )
    check(data["publications"] == 1, "Duplicate live publication")
    search = data["search"]
    papers = {p["id"]: p for p in search["assessments"]}
    relevant = {n["id"] for n in search["notes"] if n["relevant"]}
    check(
        len(papers) == search["papers_reviewed"]
        and relevant
        and {n["id"] for n in search["notes"]} == papers.keys(),
        "Live review notes",
    )
    check(
        all(papers[k]["source_url"] in example for k in relevant),
        "Missing live reference",
    )
    llm = data["llm"]
    calls = llm["per_call"]
    check(
        len(calls) == llm["calls"] > 0
        and all(
            c["authenticated"]
            and c["provider"] == data["provider"] == "deepseek"
            and c["model"] == data["model"]
            for c in calls
        ),
        "Missing authenticated model calls",
    )
    for field in ("prompt_tokens", "completion_tokens"):
        check(llm[field] == sum(c[field] for c in calls) > 0, f"Incorrect {field}")
    check(
        llm["total_tokens"] == llm["prompt_tokens"] + llm["completion_tokens"],
        "Token total",
    )
    check(
        llm["latency_seconds"] == round(sum(c["latency"] for c in calls), 3),
        "Model latency",
    )
    check(data["cost"] is not None or data["cost_reason"], "Missing cost explanation")


def main():
    try:
        validate_failures(report.load_results("failures"))
        validate_events(report.load_results("events"))
        validate_load()
        first = report.load_results("real_llm")
        second = report.load_results("real_llm_recommendation")
        validate_real_model(first)
        validate_real_model(second, "_recommendation")
        check(
            first["publication"] != second["publication"],
            "Same live run recorded twice",
        )
        cleanup = json.loads(
            (report.MEASUREMENTS / "integration_cleanup.json").read_text()
        )
        check(
            cleanup["ok"] and cleanup["leftover_running"] == 0,
            "Integration cleanup failed",
        )
        check(
            report.build() in report.REPORT.read_text()
            and report.CHART.read_text() == report.queue_chart(),
            "Report is stale. Run make report-gen",
        )
    except (
        OSError,
        KeyError,
        TypeError,
        ValueError,
        IndexError,
        ZeroDivisionError,
    ) as exc:
        raise SystemExit(f"Measurement validation failed: {exc}") from exc
    print(
        "Verified 10 recovery cases, 8 event cases, 13 load "
        "runs, 2 live reviews, cleanup and report."
    )


if __name__ == "__main__":
    main()
