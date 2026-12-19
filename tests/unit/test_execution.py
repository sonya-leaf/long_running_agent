import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from temporalio import workflow

from src.agent import TransientError
from src.config import SETTINGS
from src.models import JobSpec, WorkflowConfig
from src.orchestration.activities import Activities
from src.orchestration.job import ResearchJobWorkflow
from src.orchestration.scheduler import SchedulerWorkflow


def test_zero_does_not_disable_retry_cap():
    with pytest.raises(ValueError, match="max_attempts"):
        replace(SETTINGS, retry=replace(SETTINGS.retry, max_attempts=0))


@pytest.mark.parametrize("delay", [-0.1, float("inf"), float("nan")])
def test_simulation_requires_finite_nonnegative_delays(delay):
    with pytest.raises(ValueError, match="delay_short_max"):
        replace(SETTINGS, agent=replace(SETTINGS.agent, delay_short_max=delay))


def test_fault_injection_uses_durable_attempt_numbers():
    worker = Activities(None, transient_plan={"search": 1})

    for _ in range(2):
        with pytest.raises(TransientError, match="1/1"):
            worker._maybe_fail("search", 1)

    replacement = Activities(None, transient_plan={"search": 1})

    replacement._maybe_fail("search", 2)


def test_job_and_scheduler_use_the_same_saved_activity_limits(monkeypatch):
    execute = AsyncMock(return_value="result")

    monkeypatch.setattr(workflow, "execute_activity", execute)

    config = WorkflowConfig(
        max_attempts=5,
        initial_interval=2,
        backoff=1.5,
        maximum_interval=12,
        start_to_close_timeout=25,
    )
    job = ResearchJobWorkflow(JobSpec("job", "user"), config)
    scheduler = SchedulerWorkflow({"arrival_order": {}})

    scheduler.wcfg = config
    args = (Activities.record_status, "job", "RUNNING")

    assert asyncio.run(job._exec(*args)) == "result"

    asyncio.run(scheduler._run_scheduler_activity(*args))

    job_call, scheduler_call = execute.await_args_list

    assert job_call == scheduler_call
    assert job_call.args == (Activities.record_status,)

    options = job_call.kwargs

    assert options["args"] == ["job", "RUNNING"]
    assert options["start_to_close_timeout"] == timedelta(seconds=25)
    assert options["heartbeat_timeout"] == timedelta(seconds=25)

    retry = options["retry_policy"]

    assert retry.maximum_attempts == 5
    assert retry.initial_interval == timedelta(seconds=2)
    assert retry.backoff_coefficient == 1.5
    assert retry.maximum_interval == timedelta(seconds=12)
    assert retry.non_retryable_error_types == ["PermanentError"]
