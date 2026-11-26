import asyncio
import json
import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

from temporalio.client import Client

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src import runner  # noqa: E402
from src.config import TemporalConfig  # noqa: E402

HOST = TemporalConfig.host
NAMESPACE = TemporalConfig.namespace


def _terminate_task_queue(task_queue: str, scheduler_id: str | None = None) -> int:
    """Terminate the scheduler AND every child workflow started with
    ParentClosePolicy.ABANDON on this run's unique task queue, then verify the
    postcondition: 0 running workflows remain on the queue.

    Returns the number of workflows still running after the teardown window (0 on
    success). Children are ABANDON so terminating only the scheduler would leave
    them running; we must enumerate the queue and terminate each one.
    """
    async def _run() -> int:
        client = await Client.connect(HOST, namespace=NAMESPACE)
        q = f"TaskQueue = '{task_queue}' AND ExecutionStatus = 'Running'"
        if scheduler_id:
            try:
                await client.get_workflow_handle(scheduler_id).terminate(
                    reason="integration teardown")
            except Exception:
                pass
        # Terminate every OPEN (running) workflow on this task queue (the ABANDON
        # children). Filtering on ExecutionStatus='Running' is required: a bare
        # TaskQueue query also returns CLOSED executions, which would make the
        # 0-running postcondition impossible to satisfy.
        try:
            async for exec in client.list_workflows(query=q):
                try:
                    await client.get_workflow_handle(exec.id).terminate(
                        reason="integration teardown")
                except Exception:
                    pass
        except Exception:
            pass
        # Postcondition: wait for the queue to drain to 0 running workflows.
        for _ in range(40):
            running = 0
            try:
                async for exec in client.list_workflows(query=q):
                    running += 1
            except Exception:
                running = -1  # list failed; re-check next iteration
            if running == 0:
                return 0
            await asyncio.sleep(0.5)
        # Final count for the caller.
        n = 0
        try:
            async for exec in client.list_workflows(query=q):
                n += 1
        except Exception:
            n = -1
        return n

    return asyncio.run(_run())


def main():
    # Isolate the suite with a fresh data directory and a
    # UNIQUE scheduler workflow id + task queue per run, so a re-run never collides
    # with (or inherits) state left by an earlier run.
    run_tag = f"integration-{uuid.uuid4().hex[:10]}"
    data_dir = ROOT / "data" / run_tag
    data_dir.mkdir(parents=True, exist_ok=True)
    scheduler_id = f"scheduler-{uuid.uuid4().hex[:10]}"
    task_queue = f"research-agent-{uuid.uuid4().hex[:10]}"

    runner.kill_leftovers()
    env = {
        "HARNESS_DATA_DIR": str(data_dir),
        "HARNESS_FORCE_MOCK": "1",
        "SEARCH_PROVIDER": "mock",
        "SCHEDULER_WORKFLOW_ID": scheduler_id,
        "TEMPORAL_TASK_QUEUE": task_queue,
        "MAX_CONCURRENCY": "4",
        "MAX_PER_USER": "8",
        "QUEUE_LIMIT": "40",
        "DELAY_SHORT_MAX": "0.3",
        "DELAY_LONG_MAX": "5.0",
        "DEFAULT_DEADLINE_SECONDS": "600",
        # Bounded job history: small enough that the dedicated continue_as_new test
        # (sends many event signals) triggers a rollover, large enough that ordinary
        # tests (which send at most a few events per job) never roll over.
        "MAX_EVENTS_PER_JOB": "8",
    }
    api = None
    w = None
    code = 1
    try:
        runner.terminate_scheduler(scheduler_id)
        api = runner.start_api(env=env, port=8000)
        w = runner.start_worker(env=env)
        code = subprocess.run(
            [sys.executable, "-m", "pytest", "tests/test_integration.py", "-q", "-v"],
            cwd=str(ROOT), env={**os.environ, **env},
        ).returncode
    finally:
        if w:
            w.stop()
        if api:
            api.stop()
        # Task 6: after the tests, not just the scheduler but every ABANDON child
        # workflow must be terminated. Postcondition: 0 running workflows remain on
        # this run's unique task queue. Record the result so the validator can
        # re-check the "no leftover workflows" guarantee offline.
        leftover = _terminate_task_queue(task_queue, scheduler_id)
        cleanup = {"task_queue": task_queue,
                   "leftover_running": leftover, "ok": leftover == 0}
        result_dir = ROOT / "report" / "measurements" / "literature_summary"
        result_dir.mkdir(parents=True, exist_ok=True)
        (result_dir / "integration_cleanup.json").write_text(
            json.dumps(cleanup, indent=2))
        if leftover == 0:
            print(
                f"\nCLEANUP OK: 0 running workflows remain on task queue {task_queue}")
        else:
            print(
                f"\nCLEANUP FAILED: {leftover} running workflows remain on task queue {task_queue}")
            code = 2 if code == 0 else code
        shutil.rmtree(data_dir, ignore_errors=True)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
