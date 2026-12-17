import json
import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src import runner  # noqa: E402


def main():
    # Isolate the suite with a fresh data directory and a
    # UNIQUE scheduler workflow id + task queue per run, so a re-run never collides
    # with (or inherits) state left by an earlier run.
    run_tag = f"integration-{uuid.uuid4().hex[:10]}"
    data_dir = ROOT / "data" / run_tag
    data_dir.mkdir(parents=True, exist_ok=True)
    scheduler_id = f"scheduler-{uuid.uuid4().hex[:10]}"
    task_queue = f"research-agent-{uuid.uuid4().hex[:10]}"

    port = int(os.environ.get("HARNESS_API_PORT", "8000"))
    env = {
        "HARNESS_API_PORT": str(port),
        "HARNESS_DATA_DIR": str(data_dir),
        "HARNESS_FORCE_MOCK": "1",
        "SEARCH_PROVIDER": "mock",
        "SCHEDULER_WORKFLOW_ID": scheduler_id,
        "TEMPORAL_TASK_QUEUE": task_queue,
        "MAX_CONCURRENCY": "4",
        "MAX_PER_USER": "3",
        "QUEUE_LIMIT": "40",
        "POLICY": "fair",
        "HARNESS_API_BASE": f"http://127.0.0.1:{port}",
        "DELAY_SHORT_MAX": "0.12",
        "DELAY_LONG_MAX": "1.2",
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
        api = runner.start_api(env=env, port=port)
        w = runner.start_worker(env=env)
        code = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "tests/test_integration.py",
                "-q",
                "-vv",
                *sys.argv[1:],
            ],
            cwd=str(ROOT),
            env={**os.environ, **env},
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
        leftover = runner.terminate_task_queue(task_queue, scheduler_id)
        cleanup = {
            "task_queue": task_queue,
            "leftover_running": leftover,
            "ok": leftover == 0,
        }
        result_dir = ROOT / "report" / "measurements" / "literature_summary"
        result_dir.mkdir(parents=True, exist_ok=True)
        (result_dir / "integration_cleanup.json").write_text(
            json.dumps(cleanup, indent=2)
        )
        if leftover == 0:
            print(
                f"\nCLEANUP OK: 0 running workflows remain on task queue {task_queue}"
            )
        else:
            print(
                f"\nCLEANUP FAILED: {leftover} running workflows remain on task queue {task_queue}"
            )
            code = 2 if code == 0 else code
        if code == 0:
            shutil.rmtree(data_dir, ignore_errors=True)
        else:
            print(f"Diagnostics retained in {data_dir}")
    raise SystemExit(code)


if __name__ == "__main__":
    main()
