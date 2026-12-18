import asyncio
import logging
import os
import time

from temporalio.client import Client
from temporalio.worker import Worker

from src import config
from src.storage.registry import JobRegistry

from . import activities
from .job import ResearchJobWorkflow
from .scheduler import SchedulerWorkflow

logging.basicConfig(level=logging.INFO)


def _transient_plan() -> dict:
    plan = {}
    raw = os.environ.get("TRANSIENT_STEP", "")
    if raw:
        step, _, n = raw.partition(":")
        plan[step] = int(n or "1")
    return plan


async def main() -> None:
    cfg = config.SETTINGS
    registry = JobRegistry()
    activities.configure(
        registry,
        coverage_rate=float(os.environ.get("COVERAGE_RATE", "0.0")),
        simulate_lost_ack=bool(
            os.environ.get("SIMULATE_LOST_ACK", "0") in ("1", "true")
        ),
        transient_plan=_transient_plan(),
        permanent_step=os.environ.get("PERMANENT_STEP"),
        sync_pause_step=os.environ.get("SYNC_PAUSE_STEP"),
        sync_pause_file=os.environ.get("SYNC_PAUSE_FILE"),
    )
    client = await Client.connect(cfg.temporal.host, namespace=cfg.temporal.namespace)
    worker = Worker(
        client,
        task_queue=cfg.temporal.task_queue,
        workflows=[ResearchJobWorkflow, SchedulerWorkflow],
        activities=[
            activities.literature_step,
            activities.search_step,
            activities.save_report_step,
            activities.publish_step,
            activities.record_status,
        ],
        max_concurrent_activities=200,
    )
    print(f"worker connected to {cfg.temporal.host} (queue={cfg.temporal.task_queue})")
    # Optional readiness marker (used by experiments to measure recovery latency
    # from the moment the RESTORED worker is actually available, separate from the
    # kill instant). Written just before the worker begins polling task queues.
    ready_file = os.environ.get("WORKER_READY_FILE")
    if ready_file:
        from pathlib import Path

        Path(ready_file).write_text(str(time.time()))
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
