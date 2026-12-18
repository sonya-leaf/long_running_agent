"""Exercise retries, process restarts and the publication boundary."""

import hashlib
import time
from datetime import datetime
from pathlib import Path

from src import metrics as met

from .scenarios import ScenarioRun, save_results, simulation


class ActivityLog:
    """Read physical attempts, including those interrupted before completion."""

    def __init__(self, path: Path):
        self.path = path

    def entries(self, job: str):
        if not self.path.exists():
            return
        for line in self.path.read_text().splitlines():
            fields = line.split("\t")
            if len(fields) >= 5 and fields[1] == f"job={job}":
                yield (
                    float(fields[0]),
                    fields[2].removeprefix("step="),
                    int(fields[3].removeprefix("attempt=")),
                )

    def attempts(self, job: str) -> dict:
        attempts = {}
        for _, step, attempt in self.entries(job):
            attempts.setdefault(step, []).append(attempt)
        return attempts

    def wait_for_step(self, job: str, after: float, timeout: float = 90) -> str:
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            for timestamp, step, _ in self.entries(job):
                if timestamp > after:
                    return step
            time.sleep(0.1)
        raise TimeoutError(f"No activity for {job} after {after}")

    def wait_for_pause(
        self, job: str, stable: float = 1.5, timeout: float = 60
    ) -> dict:
        """Observe the quiet interval between planning and scheduling search."""
        until = time.monotonic() + timeout
        last = {}
        last_change = time.monotonic()
        while time.monotonic() < until:
            steps = self.attempts(job)
            if steps != last:
                last = steps
                last_change = time.monotonic()
            elif "plan_search" in steps and time.monotonic() - last_change >= stable:
                return steps
            time.sleep(0.1)
        raise TimeoutError(f"{job} did not pause after planning")

    def recovery(
        self, job: str, killed: float, ready: float, waiting: float, terminal: float
    ) -> dict:
        first = next((t for t, _, _ in self.entries(job) if t > ready), None)
        if first is None:
            raise RuntimeError(f"No activity after worker restart for {job}")
        return {
            "kill_to_ready_s": round(ready - killed, 2),
            "ready_to_first_activity_s": round(first - ready, 2),
            "ready_to_waiting_s": round(waiting - ready, 2),
            "ready_to_complete_s": round(terminal - ready, 2),
            "complete_s_from_kill": round(terminal - killed, 2),
        }


def _run(run: ScenarioRun) -> dict:
    c = run.client
    log = ActivityLog(run.data / "correlated.log")
    results = {"scenario": "literature_summary"}

    # S0 measures the same path without a failure.
    w = run.start_worker()
    j = c.create_job(tenant_id="u0", idempotency_key="s0", job_class="short")["body"][
        "job_id"
    ]
    aid = run.wait(j, "WAITING_EVENT")["pending_approval_id"]
    c.approve(j, aid)
    fin = c.wait_for_terminal(j, timeout=60)
    results["S0_baseline_no_failure"] = {"state": fin["state"]}
    run.completed_at(j)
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
    run.completed_at(j)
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
    run.completed_at(j)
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
    run.completed_at(j)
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
    run.completed_at(j)
    w.stop()

    # S5 checks that approval and draft survive an outage while waiting.
    run.reset_scheduler()
    w = run.start_worker()
    j = c.create_job(tenant_id="u5", idempotency_key="s5", job_class="short")["body"][
        "job_id"
    ]
    before = run.wait(j, "WAITING_EVENT", timeout=60)
    until = time.monotonic() + 10
    while not any(
        r["job_id"] == j and r["status"] == "WAITING_EVENT" for r in c.list_jobs()
    ):
        if time.monotonic() > until:
            raise TimeoutError("Approval snapshot was not committed")
        time.sleep(0.05)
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
    attempts = log.attempts(j)  # every completed step must be attempt 1 only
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
    run.completed_at(j)
    w.stop()

    # S6 interrupts planning and checks which activity is retried.
    run.reset_scheduler()
    w = run.start_worker()
    j = c.create_job(tenant_id="u6", idempotency_key="s6", job_class="long")["body"][
        "job_id"
    ]
    # Synchronize with the first attempt instead of assuming dispatch latency.
    started_step = log.wait_for_step(j, 0, timeout=30)
    if started_step != "plan_search":
        raise RuntimeError(f"S6 expected a running planning call, got {started_step}")
    time.sleep(0.3)  # Inside the simulated three-second model call.
    t_kill = time.time()
    w.kill()
    w = run.start_worker()
    t_ready = float((run.data / "worker.ready").read_text())
    resumed = run.wait(j, "WAITING_EVENT", timeout=90)
    t_waiting = time.time()
    attempts = log.attempts(j)  # the interrupted step must show attempt >= 2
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
    run.completed_at(j)
    w.stop()

    # S7: a three-step budget cannot complete the literature pipeline.
    run.restart_api(MAX_STEPS="3")
    w = run.start_worker(COVERAGE_RATE="1.0")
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
    run.completed_at(j)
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
    run.completed_at(j)
    w.stop()

    # S9 changes the worker limits while keeping the original workflow history.
    run.restart_api(MAX_STEPS="3")
    w = run.start_worker(COVERAGE_RATE="1.0")
    j = c.create_job(
        tenant_id="u9", idempotency_key="s9", job_class="short", max_loop_iterations=20
    )["body"]["job_id"]
    run.wait(j, "RUNNING", timeout=60)  # starts executing (mid-run)
    time.sleep(0.3)  # ensure it is mid-step, not between steps
    w.kill()
    w = run.start_worker(COVERAGE_RATE="1.0", MAX_STEPS="4")
    fin = c.wait_for_terminal(j, timeout=120)
    # the creation-time (scheduler) cap, not the restarted 4
    cap = "max steps exceeded (3)"
    results["S9_config_snapshot_replay"] = {
        "state": fin["state"],
        "error": fin["error"],
        "creation_cap": 3,
        "restart_max_steps_env": 4,
        "honored_creation_config": fin["state"] == "FAILED" and cap in fin["error"],
    }
    run.completed_at(j)
    w.stop()

    # Consistent end-to-end clock for every scenario, including worker downtime.
    registry = run.registry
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
        row = registry.get_by_idempotency_key(f"s{number}")
        result = results[f"S{number}_{name}"]
        elapsed = datetime.fromisoformat(row["completed_iso"]) - datetime.fromisoformat(
            row["created_iso"]
        )
        result.update(
            completion_seconds=round(elapsed.total_seconds(), 3),
            publications=run.publications(row["job_id"]),
            attempts=log.attempts(row["job_id"]),
            finished_steps=registry.activity_summary(row["job_id"], 100)["steps"],
        )
    return results


def main():
    with simulation("failures", ACTIVITY_START_TO_CLOSE="10") as run:
        results = _run(run)
    save_results("failures", results)


if __name__ == "__main__":
    main()
