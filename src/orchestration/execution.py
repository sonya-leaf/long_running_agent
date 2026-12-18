"""Execute activities with the retry and timeout settings saved at admission."""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from src.models import WorkflowConfig


async def run_activity(config: WorkflowConfig, fn, *args):
    timeout = timedelta(seconds=config.start_to_close_timeout)
    return await workflow.execute_activity(
        fn,
        args=list(args),
        start_to_close_timeout=timeout,
        heartbeat_timeout=timeout,
        retry_policy=RetryPolicy(
            maximum_attempts=config.max_attempts,
            initial_interval=timedelta(seconds=config.initial_interval),
            backoff_coefficient=config.backoff,
            maximum_interval=timedelta(seconds=config.maximum_interval),
            non_retryable_error_types=list(config.non_retryable_error_types),
        ),
    )
