import argparse
import hashlib
import json
import os
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

from src import config, runner
from src.api.client import HarnessClient
from src.config import ROOT
from src.models import CLOSED_STATES
from src.storage.registry import count_publications

from .report_gen import MEASUREMENTS
from .validate_results import validate_real_model

DEFAULT_QUESTION = "How do researchers evaluate retrieval-augmented generation?"
MOCK_HEADING = "# Related work (simulated)"


def call_statistics(path: Path) -> dict:
    calls = [json.loads(line) for line in path.read_text().splitlines()]

    if not calls or not all(
        c["authenticated"] and c["provider"] == "deepseek" for c in calls
    ):
        raise RuntimeError("Missing authenticated model responses")

    prompt = sum(c["prompt_tokens"] for c in calls)
    completion = sum(c["completion_tokens"] for c in calls)

    if min(prompt, completion) <= 0:
        raise RuntimeError("Missing token usage")

    return {
        "calls": len(calls),
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": prompt + completion,
        "latency_seconds": round(sum(c["latency"] for c in calls), 3),
        "per_call": calls,
    }


def wait_for_draft(client: HarnessClient, job_id: str) -> dict:
    deadline = time.monotonic() + 600
    phase = None

    while time.monotonic() < deadline:
        response = client.get_job(job_id)

        if response["status"] != 200:
            raise RuntimeError(f"Cannot read job {job_id} (HTTP {response['status']})")

        status = response["body"]

        if status["state"] in CLOSED_STATES:
            raise RuntimeError(f"{job_id} ended before approval. {status.get('error')}")

        if status.get("phase") and status["phase"] != phase:
            phase = status["phase"]

            print(f"  {phase}", flush=True)

        if status.get("awaiting_approval"):
            return status

        time.sleep(0.5)

    raise TimeoutError(f"{job_id} did not reach approval within 600 seconds")


def run_review(client: HarnessClient, question: str, data: Path) -> tuple[dict, str]:
    started = time.monotonic()
    response = client.create_job(
        tenant_id="real",
        idempotency_key="real-llm-run",
        request=question,
        max_loop_iterations=2,
        deadline_seconds=600,
    )

    if response["status"] != 202:
        raise RuntimeError(f"Admission failed. {response['body']}")

    job_id = response["body"]["job_id"]

    status = wait_for_draft(client, job_id)
    draft = client.read_report(job_id)

    if (
        not draft.strip()
        or draft.startswith(MOCK_HEADING)
        or not status["papers_reviewed"]
    ):
        raise RuntimeError("Missing live evidence or generated text")

    if not any(n["relevant"] for n in status["literature_notes"]):
        raise RuntimeError("No relevant sources. The draft was left unpublished.")

    stats = call_statistics(data / "llm_stats.jsonl")
    approved = time.monotonic()
    decision = client.approve(job_id, status["pending_approval_id"])

    if decision["status"] != 200:
        raise RuntimeError(f"Approval failed. {decision['body']}")

    final = client.wait_for_terminal(job_id, timeout=300)
    finished = time.monotonic()

    if final["state"] != "SUCCEEDED" or final.get("publication") != job_id:
        raise RuntimeError(f"Publication failed. {final.get('error')}")

    # SQLite can show success before the workflow finishes notifying its parent.
    outcome = runner.wait_for_workflow_result(job_id)

    if outcome != final["state"]:
        raise RuntimeError(f"Temporal returned {outcome} after publication")

    saved = (data / "reports" / f"{job_id}.md").read_text(encoding="utf-8")

    if saved != draft or client.read_report(job_id) != draft:
        raise RuntimeError("Published report differs from the approved draft")

    publications = count_publications(data / "registry.db", job_id)

    if publications != 1:
        raise RuntimeError(f"Expected one logical publication, got {publications}")

    activity = client.activity(job_id, limit=100)

    if activity["has_earlier_steps"]:
        raise RuntimeError("The live attempt history is incomplete")

    result = {
        "scenario": "literature_summary",
        "request": question,
        "created_iso": status["created_iso"],
        "provider": "deepseek",
        "model": config.SETTINGS.llm_model,
        "state": final["state"],
        "publication": final["publication"],
        "publications": publications,
        "search": {
            "provider": "arxiv",
            "review_rounds": status["review_search_round"],
            "papers_reviewed": status["papers_reviewed"],
            "verdict": status["related_work_verdict"],
            "reason": status["related_work_reason"],
            "assessments": status["related_work_papers"],
            "notes": status["literature_notes"],
            "search_budget_exhausted": status["search_budget_exhausted"],
        },
        "llm": stats,
        "evidence": {
            "workflow_result": outcome,
            "finished_steps": list(reversed(activity["steps"])),
            "authenticated_request": True,
            "real_output_confirmed": True,
            "mock_difference": True,
            "mock_signature": MOCK_HEADING,
            "approved_sha256": hashlib.sha256(draft.encode()).hexdigest(),
        },
        "elapsed_seconds": round(finished - started, 3),
        "approval_to_terminal_seconds": round(finished - approved, 3),
        "report_path": "example_summary.md",
        "cost": None,
        "cost_reason": "The response includes token counts without a billed amount.",
    }

    return result, saved


def run_reference(question: str) -> None:
    port = int(os.environ.get("REAL_LLM_API_PORT", "8001"))
    tag = uuid.uuid4().hex[:10]

    scheduler_id = f"scheduler-realllm-{tag}"
    task_queue = f"research-agent-realllm-{tag}"
    data = ROOT / "data" / f"real_llm-{tag}"

    data.mkdir(parents=True)

    env = {
        "HARNESS_API_PORT": str(port),
        "HARNESS_FORCE_MOCK": "0",
        "HARNESS_DATA_DIR": str(data),
        "SCHEDULER_WORKFLOW_ID": scheduler_id,
        "TEMPORAL_TASK_QUEUE": task_queue,
        "SEARCH_PROVIDER": "arxiv",
        "LLM_PROVIDER": "deepseek",
        "ARXIV_MAX_RESULTS": "3",
        "DELAY_SHORT_MAX": "0",
        "ACTIVITY_START_TO_CLOSE": "180",
        "ACTIVITY_MAX_ATTEMPTS": "2",
    }

    print(f"Reviewing {question}\nLogs in {data.relative_to(ROOT)}", flush=True)

    with ExitStack() as stack:
        stack.callback(runner.cleanup_task_queue, task_queue)
        stack.callback(runner.terminate_scheduler, scheduler_id)

        api = runner.start_api(env=env, port=port)

        stack.callback(api.stop)

        worker = runner.start_worker(env=env)

        stack.callback(worker.stop)

        client = HarnessClient(base=f"http://127.0.0.1:{port}")

        stack.callback(client.close)

        result, text = run_review(client, question, data)

    validate_real_model(result, text)
    MEASUREMENTS.mkdir(parents=True, exist_ok=True)
    (MEASUREMENTS / result["report_path"]).write_text(text, encoding="utf-8")
    (MEASUREMENTS / "real_llm_results.json").write_text(
        json.dumps(result, indent=2) + "\n", encoding="utf-8"
    )

    stats = result["llm"]

    print(
        f"Published {result['report_path']} in {result['elapsed_seconds']} s. "
        f"{stats['calls']} model calls, {stats['total_tokens']:,} tokens."
    )


def main():
    parser = argparse.ArgumentParser(description="Run one live DeepSeek review.")

    parser.add_argument("question", nargs="*")

    args = parser.parse_args()

    if not config.SETTINGS.llm_api_key:
        raise SystemExit(
            "Set LLM_API_KEY in your private .env or shell before a live run."
        )

    question = (
        " ".join(args.question) or os.getenv("LITERATURE_REQUEST") or DEFAULT_QUESTION
    )

    try:
        run_reference(question)
    except (RuntimeError, TimeoutError, ValueError) as exc:
        raise SystemExit(f"Review stopped. {exc}") from exc


if __name__ == "__main__":
    main()
