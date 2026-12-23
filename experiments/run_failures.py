import hashlib
import time
from datetime import datetime

from .scenarios import ActivityLog, ScenarioRun, save_results, simulation


def _run(run: ScenarioRun) -> dict:
    c = run.client
    log = ActivityLog(run.data / "correlated.log")
    results = {"scenario": "literature_summary"}

    w = run.start_worker(TRANSIENT_STEP="publish:1")
    j = c.create_job(tenant_id="u1", idempotency_key="s1", job_class="short")["body"][
        "job_id"
    ]

    aid = run.wait(j, "WAITING_EVENT")["pending_approval_id"]

    c.approve(j, aid)

    fin = c.wait_for_terminal(j, timeout=60)

    results["S1_transient_retry_success"] = {"state": fin["state"]}
    run.confirm_completion(j)
    w.stop()

    # S2 captures the retry limit when the scheduler starts.
    run.restart_api(ACTIVITY_MAX_ATTEMPTS="2")

    w = run.start_worker(TRANSIENT_STEP="search:5")
    j = c.create_job(tenant_id="u2", idempotency_key="s2", job_class="short")["body"][
        "job_id"
    ]

    fin = c.wait_for_terminal(j, timeout=60)
    search_attempts = log.attempts(j).get("search", [])

    results["S2_transient_exhausted"] = {
        "state": fin["state"],
        "error": fin["error"],
        "search_attempts": len(search_attempts),
        "search_attempt_numbers": search_attempts,
        "max_attempts_configured": 2,
    }
    run.confirm_completion(j)
    w.stop()
    run.restart_api()

    w = run.start_worker(PERMANENT_STEP="review_papers")
    j = c.create_job(tenant_id="u3", idempotency_key="s3", job_class="short")["body"][
        "job_id"
    ]

    fin = c.wait_for_terminal(j, timeout=60)

    results["S3_permanent"] = {
        "state": fin["state"],
        "error": fin["error"],
        "review_papers_attempts": len(log.attempts(j).get("review_papers", [])),
    }
    run.confirm_completion(j)
    w.stop()

    run.reset_scheduler()

    w = run.start_worker(SIMULATE_LOST_ACK="1")
    j = c.create_job(tenant_id="u4", idempotency_key="s4", job_class="short")["body"][
        "job_id"
    ]

    aid = run.wait(j, "WAITING_EVENT")["pending_approval_id"]

    c.approve(j, aid)

    fin = c.wait_for_terminal(j, timeout=60)

    results["S4_lost_ack"] = {
        "state": fin["state"],
        "publish_attempts": len(log.attempts(j).get("publish", [])),
    }
    run.confirm_completion(j)
    w.stop()

    run.restart_api(MAX_STEPS="3")

    w = run.start_worker(FORCE_FOLLOW_UP_SEARCH="1")
    j = c.create_job(
        tenant_id="u7", idempotency_key="s7", job_class="short", max_loop_iterations=20
    )["body"]["job_id"]

    fin = c.wait_for_terminal(j, timeout=120)

    results["S7_max_steps_exhausted"] = {
        "state": fin["state"],
        "error": fin["error"],
        "max_steps_configured": 3,
        "max_loop_iterations": 20,
        "steps_executed": fin.get("steps_executed"),
        "steps": log.attempts(j),
    }
    run.confirm_completion(j)
    w.stop()

    # S9 changes the worker limits while keeping the original workflow history.
    run.restart_api(MAX_STEPS="3")

    w = run.start_worker(FORCE_FOLLOW_UP_SEARCH="1")
    j = c.create_job(
        tenant_id="u9", idempotency_key="s9", job_class="short", max_loop_iterations=20
    )["body"]["job_id"]

    run.wait(j, "RUNNING", timeout=60)
    time.sleep(0.3)
    w.kill()

    w = run.start_worker(FORCE_FOLLOW_UP_SEARCH="1", MAX_STEPS="4")
    fin = c.wait_for_terminal(j, timeout=120)
    cap = "max steps exceeded (3)"

    results["S9_config_snapshot_replay"] = {
        "state": fin["state"],
        "error": fin["error"],
        "creation_cap": 3,
        "restart_max_steps_env": 4,
        "honored_creation_config": fin["state"] == "FAILED" and cap in fin["error"],
    }
    run.confirm_completion(j)
    w.stop()

    for name, result in results.items():
        if name.startswith("S"):
            result.update(_measure(run, log, name.split("_")[0].lower()))

    return results


def _measure(run: ScenarioRun, log: ActivityLog, key: str) -> dict:
    row = run.registry.get_by_idempotency_key(key)
    job = row["job_id"]
    created = datetime.fromisoformat(row["created_iso"])
    completed = datetime.fromisoformat(row["completed_iso"])

    return {
        "completion_seconds": round((completed - created).total_seconds(), 3),
        "publications": run.publications(job),
        "attempts": log.attempts(job),
        "finished_steps": run.registry.activity_summary(job, 100)["steps"],
    }


RECOVERY_SETTINGS = {
    "ACTIVITY_START_TO_CLOSE": "10",
    "ACTIVITY_MAX_ATTEMPTS": "3",
    "DELAY_LONG_MAX": "3",
    "STEP_BOUNDARY_DELAY_SECONDS": "5",
}


def _wait_for_trigger(
    run: ScenarioRun, log: ActivityLog, job: str, case: str
) -> str | None:
    if case == "S5":
        return run.wait_for_approval_release(job)["pending_approval_id"]

    if log.wait_for_step(job, 0, timeout=30) != "plan_search":
        raise RuntimeError("Expected planning to start first")

    if case == "S8":
        # A quiet activity log can also mean that planning is still running.
        until = time.monotonic() + 30

        while time.monotonic() < until:
            steps = run.registry.activity_summary(job, 1)["steps"]

            if steps and steps[0]["step"] == "plan_search":
                return None

            time.sleep(0.05)

        raise TimeoutError("Planning did not finish before the restart")

    return None


def _trial(run: ScenarioRun, case: str) -> dict:
    worker = run.start_worker()
    log = ActivityLog(run.data / "correlated.log")
    client = run.client
    job = client.create_job(
        "recovery", "trial", job_class="long", max_loop_iterations=1
    )["body"]["job_id"]
    result = {"job_id": job}

    if case != "S0":
        pending = _wait_for_trigger(run, log, job, case)

        time.sleep(0.5)

        killed = time.time()

        worker.kill()

        snapshot = run.registry.job_view(job)

        run.start_worker()

        ready = float((run.data / "worker.ready").read_text())

    status = run.wait_for_approval_release(job, timeout=90)
    waiting = time.time()
    approval = status["pending_approval_id"]
    draft = client.read_report(job)

    client.approve(job, approval)

    final = client.wait_for_terminal(job, timeout=60)

    run.confirm_completion(job)
    result.update(_measure(run, log, "trial"))
    result["state"] = final["state"]

    if case != "S0":
        first = log.wait_for_step(job, ready, timeout=5)
        expected = {"S5": "save_report", "S6": "plan_search", "S8": "search"}

        if first != expected[case]:
            raise RuntimeError(f"{case} resumes at {first}, expected {expected[case]}")

        result["first_activity_after_restart"] = first
        result["recovery"] = log.recovery(
            job, killed, ready, waiting, run.completed_at(job)
        )

    if case == "S5":
        result["approval_preserved"] = (
            pending == snapshot["details"]["pending_approval_id"] == approval
        )
        result["offline_sha256"] = hashlib.sha256(
            snapshot["draft"].encode()
        ).hexdigest()

        if not result["approval_preserved"] or snapshot["draft"] != draft:
            raise RuntimeError("The outage changed the pending approval or draft")

    published = client.read_report(job)
    result["draft_sha256"] = hashlib.sha256(draft.encode()).hexdigest()
    result["published_sha256"] = hashlib.sha256(published.encode()).hexdigest()

    if (
        result["state"] != "SUCCEEDED"
        or result["publications"] != 1
        or published != draft
    ):
        raise RuntimeError(f"{case} did not publish the approved draft exactly once")

    return result


def run_controls() -> None:
    cases = ["S0", "S6", "S8", "S5"]
    blocks = []

    for index in range(len(cases)):
        block = {}

        for case in cases[index:] + cases[:index]:
            print(f"Recovery block {index + 1}, {case}", flush=True)

            with simulation("recovery", **RECOVERY_SETTINGS) as run:
                block[case] = _trial(run, case)

        blocks.append(block)

    save_results(
        "controls",
        {
            "settings": RECOVERY_SETTINGS,
            "job_class": "long",
            "max_loop_iterations": 1,
            "blocks": blocks,
        },
    )


def main():
    run_controls()

    with simulation("failures", ACTIVITY_START_TO_CLOSE="10") as run:
        results = _run(run)

    save_results("failures", results)


if __name__ == "__main__":
    main()
