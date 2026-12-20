import asyncio
import logging
import os
import time
from pathlib import Path

from temporalio.client import Client
from temporalio.worker import Worker

from src import config
from src.storage.registry import JobRegistry

from .activities import Activities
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

    activities = Activities(
        registry,
        force_follow_up_search=os.getenv("FORCE_FOLLOW_UP_SEARCH") in ("1", "true"),
        simulate_lost_ack=os.getenv("SIMULATE_LOST_ACK") in ("1", "true"),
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
            activities.defer_completion,
            activities.record_status,
        ],
        max_concurrent_activities=200,
    )

    print(f"worker connected to {cfg.temporal.host} (queue={cfg.temporal.task_queue})")

    # Recovery times start when the replacement worker begins polling.
    ready_file = os.environ.get("WORKER_READY_FILE")

    if ready_file:
        Path(ready_file).write_text(str(time.time()))

    try:
        await worker.run()
    finally:
        registry.close()


if __name__ == "__main__":
    asyncio.run(main())
