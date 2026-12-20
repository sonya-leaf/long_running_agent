import dataclasses
from datetime import timedelta

from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from src import models

from .scheduler import SchedulerWorkflow


class TemporalClient:
    def __init__(
        self,
        host: str,
        namespace: str,
        task_queue: str,
        scheduler_id: str,
        policy: str = "fair",
        max_concurrency: int = 4,
        max_per_user: int = 2,
        queue_limit: int = 40,
    ):
        self.host = host
        self.namespace = namespace
        self.task_queue = task_queue
        self.scheduler_id = scheduler_id
        self.policy = policy
        self.max_concurrency = max_concurrency
        self.max_per_user = max_per_user
        self.queue_limit = queue_limit
        self._client: Client | None = None

    @property
    def client(self) -> Client:
        assert self._client is not None

        return self._client

    async def connect(self) -> "TemporalClient":
        self._client = await Client.connect(self.host, namespace=self.namespace)

        return self

    async def ensure_scheduler(self) -> None:
        # Replay must use the original limits even after a worker restart.
        from src.models import WorkflowConfig

        fresh = {
            "arrival_order": {},
            "policy": self.policy,
            "max_concurrency": self.max_concurrency,
            "max_per_user": self.max_per_user,
            "queue_limit": self.queue_limit,
            "workflow_config": dataclasses.asdict(WorkflowConfig.from_settings()),
            "task_queue": self.task_queue,
        }

        try:
            await self.client.start_workflow(
                SchedulerWorkflow,
                fresh,
                id=self.scheduler_id,
                task_queue=self.task_queue,
            )
        except WorkflowAlreadyStartedError:
            pass

    async def scheduler_load(self):
        try:
            return await self.client.get_workflow_handle(self.scheduler_id).query(
                "get_load", rpc_timeout=timedelta(seconds=4)
            )

        except Exception:
            return None

    async def submit_job(self, spec: models.JobSpec) -> None:
        handle = self.client.get_workflow_handle(self.scheduler_id)

        try:
            await handle.signal("submit", spec)
        except RPCError as exc:
            if exc.status != RPCStatusCode.NOT_FOUND:
                raise

            await self.ensure_scheduler()
            await handle.signal("submit", spec)

    async def get_admission(self, job_id: str) -> str:
        """Treat an unavailable decision as pending."""

        try:
            return await self.client.get_workflow_handle(self.scheduler_id).query(
                "get_admission", job_id, rpc_timeout=timedelta(seconds=6)
            )

        except Exception:
            return "pending"

    async def get_event_result(self, job_id: str, event_id: str):
        """Confirmed event-processing result recorded by the workflow, or None."""

        try:
            return await self.client.get_workflow_handle(job_id).query(
                "get_event_result", event_id, rpc_timeout=timedelta(seconds=1)
            )

        except RPCError:
            return None

    async def get_job_status(self, job_id: str):
        try:
            return await self.client.get_workflow_handle(job_id).query(
                "get_status", rpc_timeout=timedelta(seconds=4)
            )

        except RPCError:
            return None

    async def get_report(self, job_id: str) -> str:
        return await self.client.get_workflow_handle(job_id).query(
            "get_report", rpc_timeout=timedelta(seconds=4)
        )

    async def try_signal(self, job_id: str, event: models.ExternalEvent) -> bool:
        """Return False only when Temporal cannot find the workflow."""

        try:
            await self.client.get_workflow_handle(job_id).signal("submit_event", event)

            return True

        except RPCError as e:
            if e.status == RPCStatusCode.NOT_FOUND:
                return False

            raise

    async def notify_completion(self, job_id: str, scheduler_id: str) -> None:
        handle = self.client.get_workflow_handle(scheduler_id)

        await handle.signal("job_done", job_id, rpc_timeout=timedelta(seconds=4))

    async def cancel_queued(self, job_id: str) -> None:
        await self.ensure_scheduler()
        await self.client.get_workflow_handle(self.scheduler_id).signal(
            "cancel_queued", job_id
        )
