import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Prefer the project venv; inside a container/system Python fall back to the
# interpreter that is already running (experiments spawn API/worker child processes).
_VENV_PY = ROOT / ".venv" / "bin" / "python"
PY = str(_VENV_PY) if _VENV_PY.exists() else sys.executable


def _wait_http(port: int, timeout: float = 30.0) -> bool:
    dl = time.time() + timeout
    while time.time() < dl:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except OSError:
            time.sleep(0.3)
    return False


def _port_free(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
            return False
    except OSError:
        return True


class Proc:
    def __init__(self, proc: subprocess.Popen, tag: str, pidfile: Path | None = None):
        self.proc = proc
        self.tag = tag
        self.pidfile = pidfile

    def _remove_pidfile(self) -> None:
        if self.pidfile:
            try:
                self.pidfile.unlink(missing_ok=True)
            except Exception:
                pass

    def kill(self) -> None:
        if self.proc.poll() is None:
            try:
                self.proc.send_signal(signal.SIGKILL)
            except Exception:
                pass
            try:
                self.proc.wait(timeout=5)
            except Exception:
                pass
        self._remove_pidfile()

    def stop(self) -> None:
        # Teardown is best-effort: a process the sandbox does not let us signal must
        # not turn a successful run into a failure.
        if self.proc.poll() is None:
            try:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=10)
                except Exception:
                    self.proc.kill()
            except Exception:
                pass
        self._remove_pidfile()


def start_api(env: dict | None = None, port: int = 8000) -> Proc:
    # Wait for the port to be free (a previous run's API may still be draining).
    for _ in range(40):
        if _port_free(port):
            break
        time.sleep(0.25)
    if not _port_free(port):
        # Never connect to a foreign process: its registry and scheduler would
        # silently serve the "new" run with stale state.
        raise RuntimeError(
            f"port {port} is already in use (stale API?); set HARNESS_API_PORT to a free port")
    e = os.environ.copy()
    e.setdefault("HARNESS_API_PORT", str(port))
    e.update(env or {})
    (ROOT / "data").mkdir(exist_ok=True)
    log = open(ROOT / "data" / f"api-{port}.log", "a")
    p = subprocess.Popen([PY, "-m", "src.api_server"], cwd=str(ROOT),
                         env=e, stdout=log, stderr=subprocess.STDOUT)
    pidfile = ROOT / "data" / f"api-{port}.pid"
    pidfile.write_text(str(p.pid))
    if not _wait_http(port, 40):
        raise RuntimeError(f"API did not become ready on {port}")
    return Proc(p, "api", pidfile)


def start_worker(env: dict | None = None) -> Proc:
    e = os.environ.copy()
    e.update(env or {})
    (ROOT / "data").mkdir(exist_ok=True)
    log = open(ROOT / "data" / "worker.log", "a")
    p = subprocess.Popen([PY, "-m", "src.worker"], cwd=str(ROOT),
                         env=e, stdout=log, stderr=subprocess.STDOUT)
    pidfile = ROOT / "data" / "worker.pid"
    pidfile.write_text(str(p.pid))
    time.sleep(2.5)  # worker connects fast
    return Proc(p, "worker", pidfile)


def terminate_scheduler(scheduler_id: str) -> None:
    try:
        subprocess.run(["temporal", "workflow", "terminate", "--workflow-id", scheduler_id],
                       capture_output=True, text=True, timeout=30)
    except Exception:
        pass
    time.sleep(1.0)


async def _terminate_task_queue(task_queue: str, scheduler_id: str | None = None,
                                timeout: float = 20.0) -> int:
    """Terminate the scheduler and every workflow on a task queue, then return the
    number still running after the drain window (0 on success)."""
    import asyncio

    from temporalio.client import Client

    from .config import TemporalConfig

    client = await Client.connect(
        TemporalConfig.host, namespace=TemporalConfig.namespace)
    q = f"TaskQueue = '{task_queue}' AND ExecutionStatus = 'Running'"
    if scheduler_id:
        try:
            await client.get_workflow_handle(scheduler_id).terminate(
                reason="teardown")
        except Exception:
            pass
    try:
        async for exec in client.list_workflows(query=q):
            try:
                await client.get_workflow_handle(exec.id).terminate(
                    reason="teardown")
            except Exception:
                pass
    except Exception:
        pass
    deadline = time.time() + timeout
    while time.time() < deadline:
        running = 0
        try:
            async for _ in client.list_workflows(query=q):
                running += 1
        except Exception:
            running = -1  # list failed; re-check next iteration
        if running == 0:
            return 0
        await asyncio.sleep(0.5)
    try:
        n = 0
        async for _ in client.list_workflows(query=q):
            n += 1
        return n
    except Exception:
        return -1


def terminate_task_queue(task_queue: str, scheduler_id: str | None = None,
                         timeout: float = 20.0) -> int:
    if not task_queue:
        return 0
    try:
        import asyncio

        return asyncio.run(_terminate_task_queue(
            task_queue, scheduler_id=scheduler_id, timeout=timeout))
    except Exception:
        return -1


def cleanup_task_queue(task_queue: str) -> None:
    """Terminate every running workflow on a task queue (the ABANDON children)
    after an experiment. Best-effort: teardown must never fail the run."""
    terminate_task_queue(task_queue)


def kill_leftovers() -> None:
    """Terminate harness processes recorded in data/*.pid after a crashed run."""
    for pidfile in (ROOT / "data").glob("*.pid") if (ROOT / "data").exists() else []:
        try:
            pid = int(pidfile.read_text().strip())
            os.kill(pid, signal.SIGKILL)
        except (ValueError, ProcessLookupError, PermissionError):
            pass
        except Exception:
            pass
        try:
            pidfile.unlink(missing_ok=True)
        except Exception:
            pass
    time.sleep(1.0)
