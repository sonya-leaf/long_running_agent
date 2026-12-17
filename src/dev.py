"""One-command local simulator. Each service runs as a separate process."""

import argparse
import os
import shutil
import signal
import socket
import subprocess
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

from . import runner
from .api_client import HarnessClient
from .config import ROOT


def _start_temporal(stack: ExitStack, data: Path, port: int) -> subprocess.Popen:
    cli = shutil.which("temporal")
    if not cli:
        raise SystemExit("Install Temporal CLI first (see README.md).")
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError as exc:
            raise SystemExit(f"Temporal port {port} is unavailable: {exc}") from exc
    log = data / "temporal.log"
    with log.open("a") as stream:
        process = subprocess.Popen(
            [
                cli,
                "server",
                "start-dev",
                "--ip",
                "127.0.0.1",
                "--port",
                str(port),
                "--ui-port",
                str(port + 1000),
                "--db-filename",
                str(data / "temporal.db"),
            ],
            stdout=stream,
            stderr=subprocess.STDOUT,
        )
    stack.callback(_stop_temporal, process)
    until = time.monotonic() + 30
    while process.poll() is None and time.monotonic() < until:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return process
        except OSError:
            time.sleep(0.2)
    raise SystemExit(f"Temporal failed to start. See {log}")


def _stop_temporal(process: subprocess.Popen) -> None:
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def _demo(client: HarnessClient, decision: str, topic: str) -> None:
    result = client.create_job("alice", uuid.uuid4().hex, request=topic)
    if result["status"] != 202:
        raise SystemExit(f"Admission failed: {result}")
    job = result["body"]["job_id"]
    print(f"Created {job}")
    until = time.monotonic() + 60
    previous = None
    while time.monotonic() < until:
        state = client.get_job(job)["body"]
        phase = state.get("phase") or state["state"]
        if phase != previous:
            print(f"  {phase}", flush=True)
            previous = phase
        if state.get("awaiting_approval"):
            break
        if state["state"] not in {"QUEUED", "RUNNING", "WAITING_EVENT"}:
            raise SystemExit(f"Job ended early: {state}")
        time.sleep(0.15)
    else:
        raise SystemExit("No draft within 60 seconds")
    draft = client.read_report(job)
    print(f"\n{draft}\n")
    if decision == "cancel":
        response = client.cancel(job)
    else:
        response = client.approve(job, state["pending_approval_id"], decision)
    if response["status"] != 200:
        raise SystemExit(f"Decision failed: {response}")
    final = client.wait_for_terminal(job, timeout=30)
    expected = {"approve": "SUCCEEDED", "cancel": "CANCELLED", "reject": "FAILED"}
    if final["state"] != expected[decision] or (
        decision == "reject" and "rejected" not in final["error"]
    ):
        raise SystemExit(f"Unexpected result: {final}")
    if decision == "approve" and client.read_report(job) != draft:
        raise SystemExit("Published text differs from the approved draft")
    print(final["state"], final.get("report_path") or final.get("error"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", choices=("approve", "reject", "cancel"))
    parser.add_argument("--topic", default="Evaluation methods for graph retrieval")
    parser.add_argument(
        "--port", type=int, default=int(os.getenv("HARNESS_API_PORT", "8000"))
    )
    parser.add_argument("--temporal-port", type=int, default=7233)
    parser.add_argument(
        "--workspace",
        help="Separate local simulator directory under data/ (letters and digits)",
    )
    args = parser.parse_args()
    if args.workspace and not args.workspace.isalnum():
        parser.error("--workspace accepts letters and digits only")
    folder = f"workspace-{args.workspace}" if args.workspace else None
    data = ROOT / "data" / (folder or ("demo" if args.demo else "dev"))
    data.mkdir(parents=True, exist_ok=True)
    env = {
        "TEMPORAL_HOST": f"127.0.0.1:{args.temporal_port}",
        "TEMPORAL_NAMESPACE": "default",
        "HARNESS_DATA_DIR": str(data),
        "HARNESS_FORCE_MOCK": "1",
        "LLM_API_KEY": "",
    }
    url = f"http://127.0.0.1:{args.port}"
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        with ExitStack() as stack:
            temporal = _start_temporal(stack, data, args.temporal_port)
            worker = runner.start_worker(env)
            stack.callback(worker.stop)
            api = runner.start_api(env, args.port)
            stack.callback(api.stop)
            client = HarnessClient(url)
            stack.callback(client.close)
            load = client.load()
            print(f"Mock · {load['policy']} · {url} · logs in {data}", flush=True)
            if args.demo:
                _demo(client, args.demo, args.topic)
                return
            print(
                f"Temporal UI http://127.0.0.1:{args.temporal_port + 1000} "
                "· Ctrl+C to stop",
                flush=True,
            )
            while all(p.poll() is None for p in (temporal, worker.proc, api.proc)):
                time.sleep(0.5)
            raise SystemExit(f"A service exited. See logs in {data}")
    except KeyboardInterrupt:
        print("Stopped")


if __name__ == "__main__":
    main()
