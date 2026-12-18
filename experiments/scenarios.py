"""Isolated API, worker and persisted observations for simulated scenarios."""

import json
import time
import uuid
from contextlib import ExitStack, contextmanager
from datetime import datetime

from src import runner
from src.api.client import HarnessClient
from src.config import ROOT
from src.storage.registry import JobRegistry, count_publications

from .report_gen import MEASUREMENTS


class ScenarioRun:
    """One task queue per suite. API restarts capture new scheduler settings."""

    def __init__(self, name: str, **settings: str):
        tag = f"{name}-{uuid.uuid4().hex[:10]}"
        self.data = ROOT / "data" / tag
        self.data.mkdir(parents=True)
        self.scheduler = f"scheduler-{tag}"
        self.queue = f"research-agent-{tag}"
        self.env = {
            "HARNESS_DATA_DIR": str(self.data),
            "HARNESS_FORCE_MOCK": "1",
            "SEARCH_PROVIDER": "mock",
            "SCHEDULER_WORKFLOW_ID": self.scheduler,
            "TEMPORAL_TASK_QUEUE": self.queue,
            **settings,
        }
        self.api: runner.Proc | None = None
        self.worker: runner.Proc | None = None
        self.client = HarnessClient()
        self.registry = JobRegistry(self.data / "registry.db")

    def restart_api(self, **settings: str) -> None:
        if self.api:
            self.api.stop()
            self.reset_scheduler()
        self.api = runner.start_api(env={**self.env, **settings})

    def reset_scheduler(self) -> None:
        runner.terminate_scheduler(self.scheduler)

    def start_worker(self, **settings: str) -> runner.Proc:
        self.worker = runner.start_worker(env={**self.env, **settings})
        return self.worker

    def wait(self, job: str, state: str, timeout: float = 90) -> dict:
        """A cached projection cannot prove that a restarted worker is serving."""
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            status = self.client.get_job(job)["body"]
            if (
                status["state"] == state
                and status.get("run_id")
                and status.get("status_source") != "snapshot"
            ):
                return status
            time.sleep(0.1)
        raise TimeoutError(f"{job} did not reach {state}")

    def completed_at(self, job: str) -> float:
        until = time.monotonic() + 10
        while time.monotonic() < until:
            value = self.registry.get(job)["completed_iso"]
            if value:
                return datetime.fromisoformat(value).timestamp()
            time.sleep(0.02)
        raise TimeoutError(f"Missing terminal timestamp for {job}")

    def publications(self, job: str) -> int:
        return count_publications(self.data / "registry.db", job)


@contextmanager
def simulation(name: str, **settings: str):
    run = ScenarioRun(name, **settings)
    with ExitStack() as stack:
        stack.callback(runner.cleanup_task_queue, run.queue)
        stack.callback(run.reset_scheduler)
        stack.callback(run.registry.close)
        stack.callback(run.client.close)
        try:
            run.restart_api()
            yield run
        finally:
            if run.worker:
                run.worker.stop()
            if run.api:
                run.api.stop()


def save_results(name: str, results: dict) -> None:
    MEASUREMENTS.mkdir(parents=True, exist_ok=True)
    path = MEASUREMENTS / f"{name}_results.json"
    path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {name} measurements to {path.relative_to(ROOT)}")
