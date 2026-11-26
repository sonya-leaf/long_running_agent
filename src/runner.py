import os
import signal
import socket
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = str(ROOT / ".venv" / "bin" / "python")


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
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except Exception:
                self.proc.kill()
        self._remove_pidfile()


def start_api(env: dict | None = None, port: int = 8000) -> Proc:
    # Wait for the port to be free (a previous run's API may still be draining).
    for _ in range(40):
        if _port_free(port):
            break
        time.sleep(0.25)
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


def cleanup_task_queue(task_queue: str) -> None:
    """Terminate every OPEN (running) workflow on a task queue (the ABANDON children)
    and wait for the queue to drain to 0 running workflows. Used by experiment
    teardown so no in-flight job survives after a run."""
    if not task_queue:
        return
    try:
        import asyncio

        from temporalio.client import Client

        from .config import TemporalConfig

        async def _go():
            client = await Client.connect(TemporalConfig.host, namespace=TemporalConfig.namespace)
            q = f"TaskQueue = '{task_queue}' AND ExecutionStatus = 'Running'"
            try:
                async for exec in client.list_workflows(query=q):
                    try:
                        await client.get_workflow_handle(exec.id).terminate(reason="experiment teardown")
                    except Exception:
                        pass
            except Exception:
                pass
            for _ in range(20):
                n = 0
                try:
                    async for exec in client.list_workflows(query=q):
                        n += 1
                except Exception:
                    n = -1
                if n == 0:
                    return
                await asyncio.sleep(0.5)

        asyncio.run(_go())
    except Exception:
        pass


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
