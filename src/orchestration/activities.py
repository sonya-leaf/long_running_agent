import asyncio
import hashlib
import time
from contextlib import asynccontextmanager
from pathlib import Path

from temporalio import activity

from src import metrics, models
from src.agent import PermanentError, TransientError
from src.agent.literature import execute
from src.agent.llm import build_llm
from src.agent.publication import PublicationService, ReportStore
from src.agent.search import build_search_tool
from src.storage.registry import JobRegistry


def _seed(request: str) -> int:
    return int(hashlib.sha256(request.encode()).hexdigest()[:12], 16) % (2**31)


async def _sleep_with_heartbeat(seconds: float, every: float = 0.5) -> None:
    if seconds <= every:
        await asyncio.sleep(seconds)

        return

    slept = 0.0

    while slept < seconds:
        activity.heartbeat(slept)

        step = min(every, seconds - slept)

        await asyncio.sleep(step)
        slept += step


class Activities:
    def __init__(
        self,
        registry: JobRegistry,
        force_follow_up_search: bool = False,
        simulate_lost_ack: bool = False,
        transient_plan: dict[str, int] | None = None,
        permanent_step: str | None = None,
        sync_pause_step: str | None = None,
        sync_pause_file: str | None = None,
    ):
        self.registry = registry
        self.force_follow_up_search = force_follow_up_search
        self.transient_plan = transient_plan or {}
        self.permanent_step = permanent_step
        self.sync_pause_step = sync_pause_step
        self.sync_pause_file = sync_pause_file
        self.search = build_search_tool()
        self.report_store = ReportStore()
        self.publication = PublicationService(
            store=registry, simulate_lost_ack=simulate_lost_ack
        )

    async def _sync_gate(self, step: str) -> None:
        # Failure experiments hold an activity here while preserving heartbeats.
        if self.sync_pause_step != step or not self.sync_pause_file:
            return

        gate = Path(self.sync_pause_file)

        while gate.exists():
            activity.heartbeat("sync-gate")
            await asyncio.sleep(0.2)

    def _maybe_fail(self, step: str, attempt: int) -> None:
        """Use Temporal's durable attempt number, scoped to one Activity."""

        if self.permanent_step == step:
            raise PermanentError(f"permanent error injected on step '{step}'")

        failures = self.transient_plan.get(step, 0)

        if attempt <= failures:
            raise TransientError(
                f"transient error {attempt}/{failures} injected on step '{step}'"
            )

    @asynccontextmanager
    async def _attempt(self, step: str, job_id: str, tenant_id: str):
        """Keep start evidence even if the worker dies before recording duration."""

        info = activity.info()

        attempt = info.attempt

        metrics.correlate(job_id, step, attempt, "", "start")

        context = {
            "step": step,
            "job_id": job_id,
            "tenant_id": tenant_id,
            "attempt": attempt,
            "activity_id": info.activity_id,
            "run_id": info.workflow_run_id,
        }

        metrics.structured_log(kind="activity", **context)
        await self._sync_gate(step)

        started = time.perf_counter()
        outcome = "failed"

        try:
            self._maybe_fail(step, attempt)
            yield

            outcome = "completed"
        except asyncio.CancelledError:
            outcome = "cancelled"

            raise

        finally:
            duration = time.perf_counter() - started

            metrics.structured_log(
                kind="activity_finished",
                outcome=outcome,
                duration_s=duration,
                **context,
            )
            self.registry.record_work(
                job_id,
                duration,
                step=step,
                attempt=attempt,
                outcome=outcome,
            )

    @activity.defn
    async def defer_completion(self, job_id: str, scheduler_id: str) -> None:
        self.registry.defer_completion(job_id, scheduler_id)

    @activity.defn
    async def record_status(
        self,
        job_id: str,
        status: str,
        error: str = "",
        started_iso: str = "",
        completed_iso: str = "",
        run_id: str = "",
        details: dict | None = None,
        draft: str | None = None,
    ) -> None:
        row = self.registry.get(job_id)

        before = row["status"] if row else None
        tenant = row["tenant_id"] if row else ""
        updated = self.registry.update_status(
            job_id,
            status,
            error=error,
            started_iso=started_iso,
            completed_iso=completed_iso,
            details=details,
            draft=draft,
        )

        if not updated:
            return

        metrics.structured_log(
            kind="state_transition",
            job_id=job_id,
            tenant_id=tenant,
            state_before=before,
            state_after=status,
            run_id=run_id,
        )

    @activity.defn
    async def literature_step(
        self, spec: models.JobSpec, operation: str, data: dict, delay: float
    ):
        async with self._attempt(operation, spec.job_id, spec.tenant_id):
            await _sleep_with_heartbeat(delay)

            llm = build_llm(force_follow_up_search=self.force_follow_up_search)

            return await execute(llm, operation, spec.request, data)

    @activity.defn
    async def search_step(
        self, spec: models.JobSpec, request: str, queries: list[str], delay: float
    ) -> list:
        async with self._attempt("search", spec.job_id, spec.tenant_id):
            await _sleep_with_heartbeat(delay)

            return await self.search.search(
                request, _seed(request), 0.0, list(queries or [])
            )

    @activity.defn
    async def save_report_step(self, job_id: str, tenant_id: str, report: str) -> str:
        async with self._attempt("save_report", job_id, tenant_id):
            return self.report_store.save(job_id, report)

    @activity.defn
    async def publish_step(
        self, job_id: str, tenant_id: str, report: str, delay: float
    ) -> dict:
        async with self._attempt("publish", job_id, tenant_id):
            await _sleep_with_heartbeat(delay)

            return await self.publication.publish(job_id, report, 0.0)
