import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from temporalio import workflow

from src.config import SETTINGS
from src.models import WorkflowConfig
from src.orchestration.activities import record_status
from src.orchestration.job import ResearchJobWorkflow
from src.orchestration.scheduler import SchedulerWorkflow


def test_zero_does_not_disable_retry_cap():
    with pytest.raises(ValueError, match="max_attempts"):
        replace(SETTINGS, retry=replace(SETTINGS.retry, max_attempts=0))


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
    job = ResearchJobWorkflow()
    scheduler = SchedulerWorkflow()
    job.cfg = scheduler.wcfg = config
    args = (record_status, "job", "RUNNING")
    assert asyncio.run(job._exec(*args)) == "result"
    asyncio.run(scheduler._run_scheduler_activity(*args))

    job_call, scheduler_call = execute.await_args_list
    assert job_call == scheduler_call
    assert job_call.args == (record_status,)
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
