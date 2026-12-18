"""Only the integration runner opts into a live test stack."""

import os
from contextlib import closing

import pytest

from src.api.client import HarnessClient

from .helpers import drain_active


@pytest.fixture(scope="module")
def client():
    if os.getenv("HARNESS_INTEGRATION") != "1":
        pytest.skip("Start an isolated test stack with make integration-suite")
    with closing(HarnessClient(os.environ["HARNESS_API_BASE"])) as client:
        client.load()
        yield client
        # A saturated queue or an unanswered draft must not affect another module.
        assert drain_active(client), "Scheduler did not drain after this test module"
