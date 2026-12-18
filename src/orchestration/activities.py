import asyncio
import hashlib
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from temporalio import activity

from src import metrics, models
from src.agent import PermanentError, TransientError
from src.agent.literature import execute
from src.agent.llm import LLMClient, MockLLM, build_llm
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
        coverage_rate: float = 0.0,
        simulate_lost_ack: bool = False,
        transient_plan: Optional[dict] = None,  # {"step": n_failures}
        permanent_step: Optional[str] = None,
        sync_pause_step: Optional[str] = None,
        sync_pause_file: Optional[str] = None,
    ):
        self.registry = registry
        self.coverage_rate = coverage_rate
        self.transient_plan = transient_plan or {}
        self.permanent_step = permanent_step
        self.sync_pause_step = sync_pause_step
        self.sync_pause_file = sync_pause_file
        self.search = build_search_tool()
        self.report_store = ReportStore()
        self.publication = PublicationService(
            store=registry, simulate_lost_ack=simulate_lost_ack
        )
        self._fail_counts: dict = {}

    async def _sync_gate(self, step: str) -> None:
        # Failure experiments hold an activity here while preserving heartbeats.
        if (
            self.sync_pause_step == step
            and self.sync_pause_file
            and Path(self.sync_pause_file).exists()
        ):
            while Path(self.sync_pause_file).exists():
                activity.heartbeat("sync-gate")
                await asyncio.sleep(0.2)

    def _maybe_fail(self, step: str) -> None:
        if self.permanent_step == step:
            raise PermanentError(f"permanent error injected on step '{step}'")
        n = self.transient_plan.get(step, 0)
        if n > 0:
            count = self._fail_counts.get(step, 0)
            if count < n:
                self._fail_counts[step] = count + 1
                raise TransientError(
                    f"transient error {count + 1}/{n} injected on step '{step}'"
                )

    def _llm(self) -> LLMClient | MockLLM:
        return build_llm(coverage_rate=self.coverage_rate)

    @asynccontextmanager
    async def _attempt(self, step: str, job_id: str, tenant_id: str):
        """Keep start evidence even if the worker dies before recording duration."""
        attempt = activity.info().attempt
        metrics.correlate(job_id, step, attempt, "", "start")
        await self._sync_gate(step)
        started = time.perf_counter()
        outcome = "failed"
        try:
            self._maybe_fail(step)
            metrics.structured_log(
                kind="activity",
                step=step,
                job_id=job_id,
                tenant_id=tenant_id,
                attempt=attempt,
            )
            yield
            outcome = "completed"
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        finally:
            self.registry.record_work(
                job_id,
                time.perf_counter() - started,
                step=step,
                attempt=attempt,
                outcome=outcome,
            )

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

    async def search_step(self, spec, request, queries, delay):
        spec = models.as_obj(spec, models.JobSpec)
        async with self._attempt("search", spec.job_id, spec.tenant_id):
            await _sleep_with_heartbeat(delay)
            return await self.search.search(
                request, _seed(request), 0.0, list(queries or [])
            )

    async def save_report_step(self, job_id, tenant_id, report):
        async with self._attempt("save_report", job_id, tenant_id):
            return self.report_store.save(job_id, report)

    async def publish_step(self, job_id, tenant_id, report, delay):
        async with self._attempt("publish", job_id, tenant_id):
            await _sleep_with_heartbeat(delay)
            return await self.publication.publish(job_id, report, 0.0)


# Module-global activity instance, set by configure() (worker entrypoint).
_A: "Activities | None" = None


def _get_a() -> "Activities":
    if _A is None:
        raise RuntimeError("activities not configured (call configure())")
    return _A


def configure(registry: JobRegistry, **kwargs) -> Activities:
    global _A
    _A = Activities(registry=registry, **kwargs)
    return _A


@activity.defn
async def record_status(
    job_id: str,
    status: str,
    error: str = "",
    started_iso: str = "",
    completed_iso: str = "",
    run_id: str = "",
    details: dict | None = None,
    draft: str | None = None,
) -> None:
    await _get_a().record_status(
        job_id, status, error, started_iso, completed_iso, run_id, details, draft
    )


@activity.defn
async def literature_step(
    spec: models.JobSpec, operation: str, data: dict, delay: float
):
    a = _get_a()
    spec = models.as_obj(spec, models.JobSpec)
    async with a._attempt(operation, spec.job_id, spec.tenant_id):
        await _sleep_with_heartbeat(delay)
        return await execute(a._llm(), operation, spec.request, data)


@activity.defn
async def search_step(
    spec: models.JobSpec, request: str, queries: list, delay: float
) -> list:
    return await _get_a().search_step(spec, request, queries, delay)


@activity.defn
async def save_report_step(job_id: str, tenant_id: str, report: str) -> str:
    return await _get_a().save_report_step(job_id, tenant_id, report)


@activity.defn
async def publish_step(job_id: str, tenant_id: str, report: str, delay: float) -> dict:
    return await _get_a().publish_step(job_id, tenant_id, report, delay)
