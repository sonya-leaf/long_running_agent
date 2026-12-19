import asyncio
import atexit
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from .config import ROOT, SETTINGS


class Proc:
    """A child process owned by the current experiment, never a stale PID."""

    def __init__(self, module: str, env: dict, log_path: Path):
        self.log_path = log_path
        log_path.parent.mkdir(exist_ok=True, parents=True)

        with log_path.open("a") as log:
            self.proc = subprocess.Popen(
                [sys.executable, "-u", "-m", module],
                cwd=ROOT,
                env={**os.environ, **env},
                stdout=log,
                stderr=subprocess.STDOUT,
            )

        atexit.register(self.stop)

    def wait_ready(self, check, timeout: float = 40) -> "Proc":
        deadline = time.monotonic() + timeout

        try:
            while time.monotonic() < deadline and self.proc.poll() is None:
                if check():
                    return self

                time.sleep(0.1)

            raise RuntimeError(f"Child failed to start. See {self.log_path}")

        except BaseException:
            self.stop()

            raise

    def kill(self) -> None:
        self.proc.kill()
        self.proc.wait(timeout=5)
        atexit.unregister(self.stop)

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()

            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.kill()

        atexit.unregister(self.stop)


def start_api(env: dict, port: int | None = None) -> Proc:
    port = port or SETTINGS.api_port

    def listening() -> bool:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return True

        except OSError:
            return False

    if listening():
        raise RuntimeError(f"Port {port} is busy. Set HARNESS_API_PORT to a free port.")

    data = Path(env["HARNESS_DATA_DIR"])
    env = {**env, "HARNESS_API_PORT": str(port), "HARNESS_API_HOST": "127.0.0.1"}

    return Proc("src.api.server", env, data / "api.log").wait_ready(listening)


def start_worker(env: dict) -> Proc:
    data = Path(env["HARNESS_DATA_DIR"])

    ready = Path(env.get("WORKER_READY_FILE", data / "worker.ready"))

    ready.unlink(missing_ok=True)

    env = {**env, "WORKER_READY_FILE": str(ready)}

    return Proc("src.orchestration.worker", env, data / "worker.log").wait_ready(
        ready.is_file
    )


async def _connect() -> Client:
    cfg = SETTINGS.temporal

    return await Client.connect(cfg.host, namespace=cfg.namespace)


def wait_for_workflow_result(workflow_id: str, timeout: float = 60) -> str:
    """Keep the worker alive until Temporal commits the workflow's result."""

    async def wait():
        async with asyncio.timeout(timeout):
            client = await _connect()

            return await client.get_workflow_handle(workflow_id).result()

    return asyncio.run(wait())


async def _terminate(client: Client, workflow_id: str) -> None:
    try:
        await client.get_workflow_handle(workflow_id).terminate(
            reason="experiment teardown"
        )
    except RPCError as exc:
        if exc.status != RPCStatusCode.NOT_FOUND:
            raise


def terminate_scheduler(scheduler_id: str) -> None:
    """Use the SDK so teardown also works inside the Python-only image."""

    async def terminate():
        await _terminate(await _connect(), scheduler_id)

    asyncio.run(terminate())


async def _terminate_task_queue(
    task_queue: str, scheduler_id: str | None, timeout: float
) -> int:
    client = await _connect()

    if scheduler_id:
        await _terminate(client, scheduler_id)

    query = f"TaskQueue = '{task_queue}' AND ExecutionStatus = 'Running'"
    deadline = time.monotonic() + timeout

    while True:
        running = [item.id async for item in client.list_workflows(query=query)]

        if not running or time.monotonic() >= deadline:
            return len(running)

        for workflow_id in running:
            await _terminate(client, workflow_id)

        await asyncio.sleep(0.3)


def terminate_task_queue(
    task_queue: str, scheduler_id: str | None = None, timeout: float = 20
) -> int:
    return asyncio.run(_terminate_task_queue(task_queue, scheduler_id, timeout))


def cleanup_task_queue(task_queue: str) -> None:
    remaining = terminate_task_queue(task_queue)

    if remaining:
        raise RuntimeError(f"{remaining} workflows still running on {task_queue}")
