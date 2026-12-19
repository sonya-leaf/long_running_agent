import json
import time
import uuid
from contextlib import ExitStack, contextmanager
from datetime import datetime
from pathlib import Path

from src import runner
from src.api.client import HarnessClient
from src.config import ROOT
from src.storage.registry import JobRegistry, count_publications

from .report_gen import MEASUREMENTS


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

    def wait_for_approval_release(self, job: str, timeout: float = 60) -> dict:
        """Synchronize a worker kill with the single job in a restart scenario."""

        status = self.wait(job, "WAITING_EVENT", timeout=timeout)

        # The live query can see WAITING_EVENT before SQLite commits the draft.
        until = time.monotonic() + timeout

        while time.monotonic() < until:
            if self.registry.get(job)["status"] == "WAITING_EVENT":
                load = self.client.load()

                if load["waiting_total"] == 1 and load["running_total"] == 0:
                    return status

            time.sleep(0.1)

        raise TimeoutError(f"{job} did not release its approval slot")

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

    def confirm_completion(self, job: str) -> None:
        """Do not stop a worker between the final projection and parent notification."""

        outcome = runner.wait_for_workflow_result(job)

        if self.registry.get(job)["status"] != outcome:
            raise RuntimeError(f"Temporal and SQLite disagree for {job}")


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
