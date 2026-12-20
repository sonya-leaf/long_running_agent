import hashlib
import time
from datetime import datetime

from src import metrics as met

from .scenarios import ActivityLog, ScenarioRun, save_results, simulation


def _run(run: ScenarioRun) -> dict:
    c = run.client
    log = ActivityLog(run.data / "correlated.log")
    results = {"scenario": "literature_summary"}

    w = run.start_worker()

    j = c.create_job(tenant_id="u0", idempotency_key="s0", job_class="short")["body"][
        "job_id"
    ]

    aid = run.wait(j, "WAITING_EVENT")["pending_approval_id"]

    c.approve(j, aid)

    fin = c.wait_for_terminal(j, timeout=60)

    results["S0_baseline_no_failure"] = {"state": fin["state"]}
    run.confirm_completion(j)
    w.stop()

    run.reset_scheduler()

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

    run.reset_scheduler()

    w = run.start_worker()
    j = c.create_job(tenant_id="u5", idempotency_key="s5", job_class="short")["body"][
        "job_id"
    ]

    before = run.wait_for_approval_release(j)
    draft = c.read_report(j)
    t_kill = time.time()

    w.kill()

    offline = c.get_job(j)["body"]
    offline_draft = c.read_report(j)

    if offline.get("status_source") != "snapshot" or draft != offline_draft:
        raise RuntimeError("The waiting draft did not survive the outage")

    w = run.start_worker()
    t_ready = float((run.data / "worker.ready").read_text())
    resumed = run.wait(j, "WAITING_EVENT", timeout=60)
    t_waiting = time.time()

    aid = resumed["pending_approval_id"]

    c.approve(j, aid)

    fin = c.wait_for_terminal(j, timeout=60)
    t_terminal = time.time()
    attempts = log.attempts(j)

    results["S5_restart_between_steps"] = {
        "state_after_restart": resumed["state"],
        "snapshot_during_outage": offline["status_source"] == "snapshot",
        "approval_preserved": before["pending_approval_id"]
        == offline["pending_approval_id"]
        == aid,
        "draft_sha256": hashlib.sha256(draft.encode()).hexdigest(),
        "offline_sha256": hashlib.sha256(offline_draft.encode()).hexdigest(),
        "published_sha256": hashlib.sha256(c.read_report(j).encode()).hexdigest(),
        "recovery": log.recovery(j, t_kill, t_ready, t_waiting, t_terminal),
        "attempts": attempts,
        "recovery_summary": met.summarize_attempts(attempts),
    }
    results["S5_final"] = {"state": fin["state"]}
    run.confirm_completion(j)
    w.stop()

    run.reset_scheduler()

    w = run.start_worker()
    j = c.create_job(tenant_id="u6", idempotency_key="s6", job_class="long")["body"][
        "job_id"
    ]

    # Synchronize with the first attempt instead of assuming dispatch latency.
    started_step = log.wait_for_step(j, 0, timeout=30)

    if started_step != "plan_search":
        raise RuntimeError(f"S6 expected a running planning call, got {started_step}")

    time.sleep(0.3)

    t_kill = time.time()

    w.kill()

    w = run.start_worker()
    t_ready = float((run.data / "worker.ready").read_text())
    resumed = run.wait(j, "WAITING_EVENT", timeout=90)
    t_waiting = time.time()
    attempts = log.attempts(j)

    results["S6_restart_during_call"] = {
        "interrupted_step": started_step,
        "attempt_timeout_s": float(run.env["ACTIVITY_START_TO_CLOSE"]),
        "attempts": attempts,
        "recovery_summary": met.summarize_attempts(attempts),
    }
    c.approve(j, resumed["pending_approval_id"])

    fin = c.wait_for_terminal(j, timeout=60)
    results["S6_restart_during_call"]["recovery"] = log.recovery(
        j, t_kill, t_ready, t_waiting, time.time()
    )

    results["S6_final"] = {"state": fin["state"]}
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

    # S8 kills the worker during a durable timer between planning and search.
    run.restart_api(STEP_BOUNDARY_DELAY_SECONDS="5.0")

    w = run.start_worker()
    j = c.create_job(tenant_id="u8", idempotency_key="s8", job_class="short")["body"][
        "job_id"
    ]

    paused = log.wait_for_pause(j, stable=1.5, timeout=60)
    t_kill = time.time()

    w.kill()

    w = run.start_worker()
    t_ready = float((run.data / "worker.ready").read_text())

    # Observe the next activity before sending any external signal.
    first_activity = log.wait_for_step(j, t_ready, timeout=90)
    resumed = run.wait(j, "WAITING_EVENT", timeout=90)
    t_waiting = time.time()
    attempts = log.attempts(j)

    results["S8_recovery_between_steps"] = {
        "state_after_restart": resumed["state"],
        "steps_paused_after": list(paused.keys()),
        "attempts_after_restart": attempts,
        "recovery_summary": met.summarize_attempts(attempts),
        "plan_search_not_rerun": attempts.get("plan_search") == [1],
        "search_ran_once": attempts.get("search") == [1],
        "auto_continued": first_activity == "search",
        "first_activity_after_restart": first_activity,
        "manual_signal_used": False,
        "boundary_type": "workflow_step_boundary_auto",
    }
    aid = resumed["pending_approval_id"]

    c.approve(j, aid)

    fin = c.wait_for_terminal(j, timeout=60)
    results["S8_recovery_between_steps"]["recovery"] = log.recovery(
        j, t_kill, t_ready, t_waiting, time.time()
    )

    results["S8_final"] = {"state": fin["state"]}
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

    for number, name in enumerate(
        (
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
    ):
        result = results[f"S{number}_{name}"]

        result.update(_measure(run, log, f"s{number}"))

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


def run_controls() -> None:
    controls = {}

    for case, job_class, pause in (("S6", "long", 0), ("S8", "short", 5)):
        with simulation(
            "control",
            ACTIVITY_START_TO_CLOSE="10",
            STEP_BOUNDARY_DELAY_SECONDS=str(pause),
        ) as run:
            run.start_worker()

            job = run.client.create_job(f"u{case[1:]}", case, job_class=job_class)[
                "body"
            ]["job_id"]
            status = run.wait(job, "WAITING_EVENT")

            run.client.approve(job, status["pending_approval_id"])
            run.confirm_completion(job)

            log = ActivityLog(run.data / "correlated.log")

            controls[case] = {
                "state": run.registry.get(job)["status"],
                "job_class": job_class,
                "boundary_delay_seconds": pause,
                **_measure(run, log, case),
            }

    save_results("controls", controls)


def main():
    with simulation("failures", ACTIVITY_START_TO_CLOSE="10") as run:
        results = _run(run)

    save_results("failures", results)
    run_controls()


if __name__ == "__main__":
    main()
