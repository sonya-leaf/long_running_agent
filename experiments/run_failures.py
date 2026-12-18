import hashlib
import json
import time
import uuid
from datetime import datetime
from pathlib import Path

from src import metrics as met
from src import runner
from src.api_client import HarnessClient
from src.registry import JobRegistry, count_publications

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "failures"

# Module-global API handle for scenarios that use a different scheduler.
# config (e.g. max_attempts=2) can restart the API with a modified env.
api = None
# Run-unique scheduler workflow id + task queue (set in main) so a stale/overloaded
# scheduler from a prior run sharing the default "scheduler" id can never bleed into
# this run and cause spurious admission rejections (same isolation the integration
# suite uses). _restart_api and every scenario terminate THIS scheduler id.
RUN_SCHEDULER = "scheduler-failures"
RUN_TASK_QUEUE = "research-agent-failures"


def _first_correlate_after(job_id: str, t0: float) -> float | None:
    """Timestamp (epoch) of the first activity-correlate line for `job_id` logged
    strictly after t0 — i.e. the first activity the RESTORED worker actually picked
    up. None if the job logged nothing after t0."""
    p = DATA / "correlated.log"
    if not p.exists():
        return None
    for line in p.read_text().splitlines():
        if f"job={job_id}" not in line:
            continue
        try:
            ts = float(line.split("\t")[0])
        except (ValueError, IndexError):
            continue
        if ts > t0:
            return ts
    return None


def _wait_first_activity_after(
    job_id: str, t0: float, timeout: float = 90
) -> str | None:
    """Wait until the RESTORED worker picks up its first Activity for `job_id`
    strictly after t0 (the worker-ready instant) and return that step's name. This
    is the auto-resume proof for the restart-between-steps scenario — the workflow
    resumed computational work on its own, with no manual/external signal. None if
    no activity appears within the window."""
    dl = time.time() + timeout
    while time.time() < dl:
        p = DATA / "correlated.log"
        if p.exists():
            for line in p.read_text().splitlines():
                if f"job={job_id}" not in line:
                    continue
                try:
                    ts = float(line.split("\t")[0])
                except (ValueError, IndexError):
                    continue
                if ts > t0:
                    parts = line.split("\t")
                    return parts[2].split("=")[1]
        time.sleep(0.1)
    return None


def _wait_ready(ready_file: Path, timeout: float = 40.0) -> float | None:
    """Return the epoch timestamp at which the restarted worker wrote its readiness
    marker (WORKER_READY_FILE), or None if it never became ready within the window."""
    dl = time.time() + timeout
    while time.time() < dl:
        if ready_file.exists():
            try:
                return float(ready_file.read_text().strip())
            except (ValueError, OSError):
                return None
        time.sleep(0.05)
    return None


def _restart_api(env: dict) -> None:
    """Stop the current API (and its scheduler) and start a fresh one with `env`.
    Used to make the SchedulerWorkflow capture a different durable config (e.g.
    ACTIVITY_MAX_ATTEMPTS=2) for a specific scenario without disturbing others."""
    global api
    if api:
        api.stop()
    runner.terminate_scheduler(RUN_SCHEDULER)
    api = runner.start_api(env=env)


def _wait_state(c, jid, wanted, timeout=120):
    dl = time.time() + timeout
    while time.time() < dl:
        s = c.get_job(jid)["body"]
        if (
            s["state"] in wanted
            and s.get("run_id")
            and s.get("status_source") != "snapshot"
        ):
            return s
        time.sleep(0.4)
    raise TimeoutError(f"{jid} did not reach {wanted}")


def _wait_projection(job_id: str) -> None:
    registry = JobRegistry(DATA / "registry.db")
    try:
        until = time.monotonic() + 10
        while not registry.get(job_id)["completed_iso"]:
            if time.monotonic() >= until:
                raise TimeoutError(f"{job_id}: terminal status was not persisted")
            time.sleep(0.05)
    finally:
        registry.close()


def _pub_count(job_id: str) -> int:
    return count_publications(DATA / "registry.db", job_id)


def _step_attempts(job_id: str) -> dict:
    p = DATA / "correlated.log"
    out = {}
    if not p.exists():
        return out
    for line in p.read_text().splitlines():
        if f"job={job_id}" not in line:
            continue
        parts = line.split("\t")
        step = parts[2].split("=")[1]
        att = int(parts[3].split("=")[1])
        out.setdefault(step, []).append(att)
    return out


def _wait_paused(job_id: str, stable: float = 1.5, timeout: float = 60) -> dict:
    """Wait until the job has run plan_search (completed) and then gone quiet: no
    further correlate lines for `stable` seconds. This means the worker is paused
    at the sync gate between plan_search and search."""
    dl = time.time() + timeout
    last = None
    last_change = time.time()
    while time.time() < dl:
        steps = _step_attempts(job_id)
        key = frozenset((s, tuple(a)) for s, a in steps.items())
        if "plan_search" in steps and key == last:
            if time.time() - last_change >= stable:
                return steps
        elif key != last:
            last = key
            last_change = time.time()
        time.sleep(0.1)
    raise TimeoutError(f"job {job_id} did not pause after plan_search")


def _recovery_block(
    job_id: str,
    t_kill: float,
    t_ready: float,
    t_waiting: float | None,
    t_terminal: float | None,
) -> dict:
    """Measure recovery from restored-worker readiness, not from the kill instant."""
    if not t_ready:
        raise RuntimeError("Missing worker readiness timestamp")
    first = _first_correlate_after(job_id, t_ready)
    return {
        "kill_to_ready_s": round(t_ready - t_kill, 2) if t_ready else None,
        "ready_to_first_activity_s": round(first - t_ready, 2)
        if (first and t_ready)
        else None,
        "ready_to_waiting_s": round(t_waiting - t_ready, 2)
        if (t_waiting and t_ready)
        else None,
        "ready_to_complete_s": round(t_terminal - t_ready, 2)
        if (t_terminal and t_ready)
        else None,
        "complete_s_from_kill": round(t_terminal - t_kill, 2) if t_terminal else None,
    }


def main():
    global DATA, RUN_SCHEDULER, RUN_TASK_QUEUE
    # Run-unique scheduler + task queue so a leftover overloaded scheduler from a
    # prior run can never reject jobs here (admission isolation).
    RUN_SCHEDULER = f"scheduler-failures-{uuid.uuid4().hex[:10]}"
    RUN_TASK_QUEUE = f"research-agent-failures-{uuid.uuid4().hex[:10]}"
    runner.terminate_scheduler(RUN_SCHEDULER)
    DATA = ROOT / "data" / RUN_TASK_QUEUE
    DATA.mkdir(parents=True)
    env = {
        "ACTIVITY_START_TO_CLOSE": "10",
        "HARNESS_DATA_DIR": str(DATA),
        "HARNESS_FORCE_MOCK": "1",
        "SEARCH_PROVIDER": "mock",
        "SCHEDULER_WORKFLOW_ID": RUN_SCHEDULER,
        "TEMPORAL_TASK_QUEUE": RUN_TASK_QUEUE,
    }
    try:
        _run(env)
    finally:
        if api:
            api.stop()
        runner.terminate_scheduler(RUN_SCHEDULER)
        runner.cleanup_task_queue(RUN_TASK_QUEUE)  # 0 running workflows after the run


def _run(env):
    _restart_api(env)  # fresh API + scheduler with the base (default) durable config
    c = HarnessClient()
    results = {"scenario": "literature_summary"}

    # S0 baseline (no failure): completion time without a failure.
    w = runner.start_worker(env=env)
    j = c.create_job(tenant_id="u0", idempotency_key="s0", job_class="short")["body"][
        "job_id"
    ]
    t0 = time.time()
    _wait_state(c, j, {"WAITING_EVENT"})
    aid = c.get_job(j)["body"]["pending_approval_id"]
    c.approve(j, aid)
    fin = c.wait_for_terminal(j, timeout=60)
    results["S0_baseline_no_failure"] = {
        "state": fin["state"],
        "completion_seconds": round(time.time() - t0, 2),
        "publications": _pub_count(j),
    }
    _wait_projection(j)
    w.stop()

    runner.terminate_scheduler(RUN_SCHEDULER)
    w = runner.start_worker(env={**env, "TRANSIENT_STEP": "publish:1"})
    j = c.create_job(tenant_id="u1", idempotency_key="s1", job_class="short")["body"][
        "job_id"
    ]
    t1 = time.time()
    _wait_state(c, j, {"WAITING_EVENT"})
    aid = c.get_job(j)["body"]["pending_approval_id"]
    c.approve(j, aid)
    fin = c.wait_for_terminal(j, timeout=60)
    results["S1_transient_retry_success"] = {
        "state": fin["state"],
        "completion_seconds": round(time.time() - t1, 2),
        "publications": _pub_count(j),
        "attempts": _step_attempts(j),
    }
    _wait_projection(j)
    w.stop()

    # S2: transient errors exhaust after the durable max_attempts=2.
    # WorkflowConfig is captured at scheduler creation from the API env; to actually
    # use max_attempts=2 everywhere (API -> scheduler -> workflow -> retry policy),
    # restart the API with ACTIVITY_MAX_ATTEMPTS=2 so the scheduler's durable config
    # is 2 (the worker env alone would be ignored: the workflow uses the durable
    # config, never mutable env). Raw results must show exactly 2 attempts.
    _restart_api({**env, "ACTIVITY_MAX_ATTEMPTS": "2"})
    w = runner.start_worker(env={**env, "TRANSIENT_STEP": "search:5"})
    j = c.create_job(tenant_id="u2", idempotency_key="s2", job_class="short")["body"][
        "job_id"
    ]
    fin = c.wait_for_terminal(j, timeout=60)
    results["S2_transient_exhausted"] = {
        "state": fin["state"],
        "error": fin["error"],
        "search_attempts": len(_step_attempts(j).get("search", [])),
        "search_attempt_numbers": _step_attempts(j).get("search", []),
        "max_attempts_configured": 2,
    }
    _wait_projection(j)
    w.stop()
    _restart_api(env)  # restore the default durable config for the remaining scenarios

    runner.terminate_scheduler(RUN_SCHEDULER)
    w = runner.start_worker(env={**env, "PERMANENT_STEP": "review_papers"})
    j = c.create_job(tenant_id="u3", idempotency_key="s3", job_class="short")["body"][
        "job_id"
    ]
    fin = c.wait_for_terminal(j, timeout=60)
    results["S3_permanent"] = {
        "state": fin["state"],
        "error": fin["error"],
        "review_papers_attempts": len(_step_attempts(j).get("review_papers", [])),
    }
    _wait_projection(j)
    w.stop()

    runner.terminate_scheduler(RUN_SCHEDULER)
    w = runner.start_worker(env={**env, "SIMULATE_LOST_ACK": "1"})
    j = c.create_job(tenant_id="u4", idempotency_key="s4", job_class="short")["body"][
        "job_id"
    ]
    _wait_state(c, j, {"WAITING_EVENT"})
    aid = c.get_job(j)["body"]["pending_approval_id"]
    c.approve(j, aid)
    fin = c.wait_for_terminal(j, timeout=60)
    results["S4_lost_ack"] = {
        "state": fin["state"],
        "publications": _pub_count(j),
        "publish_attempts": len(_step_attempts(j).get("publish", [])),
    }
    _wait_projection(j)
    w.stop()

    # S5: clean restart BETWEEN steps. The job is idle at WAITING_EVENT (all step
    # results durably persisted, no activity in flight). The worker is killed and
    # restarted; the job returns to WAITING with no completed step re-run, then
    # completes. Recovery timing is split from the restored-worker-ready instant.
    runner.terminate_scheduler(RUN_SCHEDULER)
    w = runner.start_worker(env=env)
    j = c.create_job(tenant_id="u5", idempotency_key="s5", job_class="short")["body"][
        "job_id"
    ]
    before = _wait_state(c, j, {"WAITING_EVENT"}, timeout=60)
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
    ready_file = DATA / "ready_s5.marker"
    ready_file.unlink(missing_ok=True)
    w = runner.start_worker(env={**env, "WORKER_READY_FILE": str(ready_file)})
    t_ready = _wait_ready(ready_file)
    resumed = _wait_state(c, j, {"WAITING_EVENT"}, timeout=60)
    t_waiting = time.time()
    aid = c.get_job(j)["body"]["pending_approval_id"]
    c.approve(j, aid)
    fin = c.wait_for_terminal(j, timeout=60)
    t_terminal = time.time()
    attempts = _step_attempts(j)  # every completed step must be attempt 1 only
    results["S5_restart_between_steps"] = {
        "state_after_restart": resumed["state"],
        "snapshot_during_outage": offline["status_source"] == "snapshot",
        "approval_preserved": before["pending_approval_id"]
        == offline["pending_approval_id"]
        == aid,
        "draft_sha256": hashlib.sha256(draft.encode()).hexdigest(),
        "offline_sha256": hashlib.sha256(offline_draft.encode()).hexdigest(),
        "published_sha256": hashlib.sha256(c.read_report(j).encode()).hexdigest(),
        "recovery": _recovery_block(j, t_kill, t_ready, t_waiting, t_terminal),
        "attempts": attempts,
        "recovery_summary": met.summarize_attempts(attempts),
    }
    results["S5_final"] = {"state": fin["state"], "publications": _pub_count(j)}
    _wait_projection(j)
    w.stop()

    # S6: restart DURING an activity (a long step is mid-call). After restart the
    # interrupted step is retried (attempt >= 2) per the retry policy.
    runner.terminate_scheduler(RUN_SCHEDULER)
    w = runner.start_worker(env=env)
    j = c.create_job(tenant_id="u6", idempotency_key="s6", job_class="long")["body"][
        "job_id"
    ]
    # Synchronize with the first attempt instead of assuming dispatch latency.
    started_step = _wait_first_activity_after(j, 0, timeout=30)
    if started_step != "plan_search":
        raise RuntimeError(f"S6 expected a running planning call, got {started_step}")
    time.sleep(0.3)  # Inside the simulated three-second model call.
    t_kill = time.time()
    w.kill()
    ready_file = DATA / "ready_s6.marker"
    ready_file.unlink(missing_ok=True)
    w = runner.start_worker(env={**env, "WORKER_READY_FILE": str(ready_file)})
    t_ready = _wait_ready(ready_file)
    _wait_state(c, j, {"WAITING_EVENT"}, timeout=90)
    t_waiting = time.time()
    attempts = _step_attempts(j)  # the interrupted step must show attempt >= 2
    results["S6_restart_during_call"] = {
        "interrupted_step": started_step,
        "attempt_timeout_s": float(env["ACTIVITY_START_TO_CLOSE"]),
        "recovery": _recovery_block(j, t_kill, t_ready, t_waiting, None),
        "attempts": attempts,
        "recovery_summary": met.summarize_attempts(attempts),
    }
    s = c.get_job(j)["body"]
    if s["state"] == "WAITING_EVENT":
        aid = s["pending_approval_id"]
        c.approve(j, aid)
        s = c.wait_for_terminal(j, timeout=60)
        results["S6_restart_during_call"]["recovery"] = _recovery_block(
            j, t_kill, t_ready, t_waiting, time.time()
        )
    results["S6_final"] = {"state": s["state"], "publications": _pub_count(j)}
    _wait_projection(j)
    w.stop()

    # S7: a three-step budget cannot complete the literature pipeline.
    _restart_api({**env, "MAX_STEPS": "3"})
    w = runner.start_worker(env={**env, "COVERAGE_RATE": "1.0"})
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
        "steps": _step_attempts(j),
    }
    _wait_projection(j)
    w.stop()

    # S8: recovery between steps at a GENUINE workflow boundary, AUTO-RESUMED. The
    # scheduler is created with a durable step_boundary_delay_seconds=5 config, so
    # the job's workflow idles at the boundary AFTER plan_search fully completes (its
    # result is in history) and BEFORE search is scheduled — a WORKFLOW-level durable
    # Timer, NOT a pause inside an activity and NOT WAITING_EVENT. The worker is
    # killed at this boundary, then restarted: NO manual release-step (and no other
    # external signal) is sent. The completed plan_search step must NOT be re-run
    # (attempt [1] only), the next step (search) must run EXACTLY once (attempt [1],
    # never started before the kill), and the job must auto-continue to completion.
    # Recovery is proven by the first Activity the restored worker actually picks up
    # (search, via correlated.log) and measured as ready -> first-activity latency —
    # NOT by reaching WAITING_EVENT (approval waiting is not a computational-step
    # recovery proof).
    # scheduler durable config
    _restart_api({**env, "STEP_BOUNDARY_DELAY_SECONDS": "5.0"})
    w = runner.start_worker(env=env)
    j = c.create_job(tenant_id="u8", idempotency_key="s8", job_class="short")["body"][
        "job_id"
    ]
    # plan_search done, next not started (workflow idle at the boundary Timer)
    paused = _wait_paused(j, stable=1.5, timeout=60)
    t_kill = time.time()
    w.kill()
    ready_file = DATA / "ready_s8.marker"
    ready_file.unlink(missing_ok=True)
    w = runner.start_worker(env={**env, "WORKER_READY_FILE": str(ready_file)})
    t_ready = _wait_ready(ready_file)
    # NO release_step / external signal: the boundary Timer elapses and the workflow
    # schedules the next step (search) on its own. Wait for the first activity the
    # restored worker picks up (search), then let it reach WAITING_EVENT for the
    # approval that completes the job.
    first_activity = _wait_first_activity_after(j, t_ready, timeout=90)
    resumed = _wait_state(c, j, {"WAITING_EVENT"}, timeout=90)
    t_waiting = time.time()
    attempts = _step_attempts(j)
    results["S8_recovery_between_steps"] = {
        "state_after_restart": resumed["state"],
        "recovery": _recovery_block(j, t_kill, t_ready, t_waiting, None),
        "steps_paused_after": list(paused.keys()),
        "attempts_after_restart": attempts,
        "recovery_summary": met.summarize_attempts(attempts),
        "plan_search_not_rerun": attempts.get("plan_search") == [1],
        "search_ran_once": attempts.get("search") == [1],
        # Auto-resume proven by the first activity the RESTORED worker executed after
        # t_ready (search) — the workflow resumed computational work on its own,
        # before any approval; reaching WAITING_EVENT is not used as the proof.
        "auto_continued": first_activity is not None,
        "first_activity_after_restart": first_activity,
        "manual_signal_used": False,
        "boundary_type": "workflow_step_boundary_auto",
    }
    aid = resumed["pending_approval_id"]
    c.approve(j, aid)
    fin = c.wait_for_terminal(j, timeout=60)
    results["S8_recovery_between_steps"]["recovery"] = _recovery_block(
        j, t_kill, t_ready, t_waiting, time.time()
    )
    results["S8_final"] = {"state": fin["state"], "publications": _pub_count(j)}
    _wait_projection(j)
    w.stop()
    _restart_api(env)  # restore the default durable config for the remaining scenarios

    # S9: replay with a changed worker configuration. The job's
    # WorkflowConfig is captured at scheduler/job creation and is durable; a worker
    # restart with a DIFFERENT MAX_STEPS must NOT change an already-running job.
    # Use coverage_rate=1.0 to request follow-up searches and exhaust its
    # (creation-time) MAX_STEPS on its own, reaching a terminal state without an
    # approval — no manual approval is needed.
    _restart_api({**env, "MAX_STEPS": "3"})
    w = runner.start_worker(env={**env, "COVERAGE_RATE": "1.0"})
    j = c.create_job(
        tenant_id="u9", idempotency_key="s9", job_class="short", max_loop_iterations=20
    )["body"]["job_id"]
    _wait_state(c, j, {"RUNNING"}, timeout=60)  # starts executing (mid-run)
    time.sleep(0.3)  # ensure it is mid-step, not between steps
    w.kill()
    w = runner.start_worker(env={**env, "COVERAGE_RATE": "1.0", "MAX_STEPS": "4"})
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
    _wait_projection(j)
    w.stop()

    # Consistent end-to-end clock for every scenario, including worker downtime.
    registry = JobRegistry(DATA / "registry.db")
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
            publications=_pub_count(row["job_id"]),
            attempts=_step_attempts(row["job_id"]),
            finished_steps=registry.activity_summary(row["job_id"], 100)["steps"],
        )
    registry.close()
    print("\n=== PART 1 RESULTS ===")
    print(json.dumps(results, indent=2))
    out = ROOT / "report" / "measurements" / "literature_summary"
    out.mkdir(parents=True, exist_ok=True)
    (out / "failures_results.json").write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
