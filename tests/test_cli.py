"""Client-side behavior independent of Temporal and API credentials."""

import json
from unittest.mock import Mock

import httpx
import pytest

from src import cli


@pytest.fixture
def client(monkeypatch):
    stub = Mock(spec=cli.HarnessClient)
    monkeypatch.setattr(cli, "HarnessClient", lambda url: stub)
    return stub


def test_submit_stdout_is_only_the_reusable_id(client, capsys):
    client.create_job.return_value = {"status": 202, "body": {"job_id": "job-1"}}
    assert cli.main(["submit", "Topic", "--key", "k1"]) == 0
    assert capsys.readouterr().out == "job-1\n"
    client.create_job.assert_called_once_with("alice", "k1", "Topic", "short", 600)
    client.close.assert_called_once()


def test_wait_stops_on_a_pending_decision(client, capsys, monkeypatch):
    monkeypatch.setattr(cli.time, "sleep", lambda _: None)
    ready = {
        "state": "WAITING_EVENT",
        "awaiting_approval": True,
        "pending_approval_id": "a1",
    }
    client.get_job.side_effect = [
        {"status": 200, "body": {"state": "RUNNING"}},
        {"status": 200, "body": ready},
    ]
    assert cli.main(["--json", "status", "id", "--wait", "5"]) == 0
    assert json.loads(capsys.readouterr().out) == ready


def test_lost_decision_response_prints_retry_identity(client, capsys):
    client.approve.side_effect = httpx.ReadTimeout("Lost response")
    assert cli.main(["approve", "id", "a1", "--event-id", "e1"]) == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert "Retry with --event-id e1" in output.err
    client.approve.assert_called_once_with("id", "a1", "approve", "e1")


def test_report_preserves_whitespace(client, capsys):
    client.read_report.return_value = "Résumé\n\n"
    assert cli.main(["report", "id"]) == 0
    assert capsys.readouterr().out == "Résumé\n\n"


def test_invalid_approval_is_not_reported_as_success(client, capsys):
    client.approve.return_value = {"status": 200, "body": {"outcome": "late_approval"}}
    assert cli.main(["reject", "id", "wrong"]) == 1
    assert "late_approval" in capsys.readouterr().err


@pytest.mark.parametrize(
    "args", [["--port", "0", "list"], ["status", "id", "--wait", "-1"]]
)
def test_bad_flags_are_rejected_before_connection(args):
    with pytest.raises(SystemExit) as exc:
        cli.main(args)
    assert exc.value.code == 2
