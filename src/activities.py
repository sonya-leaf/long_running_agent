import asyncio
import hashlib
import time
from pathlib import Path
from typing import Optional

from temporalio import activity

from . import agent, metrics, models
from .registry import JobRegistry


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
        self.search = agent.build_search_tool()
        self.report_store = agent.ReportStore()
        self.publication = agent.PublicationService(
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
        # The attempt was already counted by _start_correlate().
        if self.permanent_step == step:
            raise agent.PermanentError(f"permanent error injected on step '{step}'")
        n = self.transient_plan.get(step, 0)
        if n > 0:
            count = self._fail_counts.get(step, 0)
            if count < n:
                self._fail_counts[step] = count + 1
                raise agent.TransientError(
                    f"transient error {count + 1}/{n} injected on step '{step}'"
                )

    def _start_correlate(self, step: str, job_id: str) -> None:
        # Log before the sync gate so killed attempts are still counted.
        metrics.correlate(job_id, step, activity.info().attempt, "", "start")

    def _llm(self) -> agent.LLMClient | agent.MockLLM:
        return agent.build_llm(coverage_rate=self.coverage_rate)

    def _log_step(self, step: str, job_id: str, tenant_id: str = "") -> None:
        metrics.structured_log(
            kind="activity",
            step=step,
            job_id=job_id,
            tenant_id=tenant_id,
            attempt=activity.info().attempt,
        )

    async def record_status(
        self,
        job_id: str,
        status: str,
        error: str = "",
        started_iso: str = "",
        completed_iso: str = "",
        run_id: str = "",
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
        self._start_correlate("search", spec.job_id)
        await self._sync_gate("search")
        t0 = time.perf_counter()
        try:
            self._maybe_fail("search")
            self._log_step("search", spec.job_id, spec.tenant_id)
            await _sleep_with_heartbeat(delay)
            return await self.search.search(
                request, _seed(request), 0.0, list(queries or [])
            )
        finally:
            self.registry.record_work(spec.job_id, time.perf_counter() - t0)

    async def save_report_step(self, job_id, tenant_id, report):
        self._start_correlate("save_report", job_id)
        await self._sync_gate("save_report")
        t0 = time.perf_counter()
        try:
            self._log_step("save_report", job_id, tenant_id)
            return self.report_store.save(job_id, report)
        finally:
            self.registry.record_work(job_id, time.perf_counter() - t0)

    async def publish_step(self, job_id, tenant_id, report, delay):
        self._start_correlate("publish", job_id)
        await self._sync_gate("publish")
        t0 = time.perf_counter()
        try:
            self._maybe_fail("publish")
            self._log_step("publish", job_id, tenant_id)
            await _sleep_with_heartbeat(delay)
            return await self.publication.publish(job_id, report, 0.0)
        finally:
            self.registry.record_work(job_id, time.perf_counter() - t0)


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
) -> None:
    await _get_a().record_status(
        job_id, status, error, started_iso, completed_iso, run_id
    )


@activity.defn
async def literature_step(
    spec: models.JobSpec, operation: str, data: dict, delay: float
):
    from .literature import execute

    a = _get_a()
    spec = models.as_obj(spec, models.JobSpec)
    a._start_correlate(operation, spec.job_id)
    await a._sync_gate(operation)
    t0 = time.perf_counter()
    try:
        a._maybe_fail(operation)
        a._log_step(operation, spec.job_id, spec.tenant_id)
        await _sleep_with_heartbeat(delay)
        return await execute(a._llm(), operation, spec.request, data)
    finally:
        a.registry.record_work(spec.job_id, time.perf_counter() - t0)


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
