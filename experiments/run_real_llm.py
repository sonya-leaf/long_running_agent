import json
import os
import shutil
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src import runner  # noqa: E402
from src import config  # noqa: E402
from src.api_client import HarnessClient  # noqa: E402

DATA = ROOT / "data" / "real_llm"


def main():
    global DATA
    if not config.SETTINGS.llm_api_key:
        print("BLOCKER: no LLM_API_KEY in .env; the real-LLM run cannot proceed. "
              "Set LLM_PROVIDER=deepseek and LLM_API_KEY in .env, then re-run.")
        return 1
    request = " ".join(sys.argv[1:]) or os.environ.get("LITERATURE_REQUEST", "")
    port = int(os.environ.get("REAL_LLM_API_PORT", "8001"))
    # Isolate this run with a unique scheduler, task queue and data directory.
    tag = uuid.uuid4().hex[:10]
    scheduler_id = f"scheduler-realllm-{tag}"
    task_queue = f"research-agent-realllm-{tag}"
    DATA = ROOT / "data" / f"real_llm-{tag}"
    runner.terminate_scheduler(scheduler_id)
    if DATA.exists():
        shutil.rmtree(DATA)
    DATA.mkdir(parents=True)
    env = {
        "HARNESS_API_PORT": str(port),
        "HARNESS_FORCE_MOCK": "0",
        "HARNESS_DATA_DIR": str(DATA),
        "SCHEDULER_WORKFLOW_ID": scheduler_id,
        "TEMPORAL_TASK_QUEUE": task_queue,
        # A real-model demonstration should exercise the reviewer's actual search
        # loop. Set REAL_SEARCH_PROVIDER=mock only for an offline diagnostic run.
        "SEARCH_PROVIDER": os.environ.get("REAL_SEARCH_PROVIDER", "arxiv"),
        "LLM_PROVIDER": config.SETTINGS.llm_provider,
        "DELAY_SHORT_MAX": "0.0",
        # PDF download/extraction plus a real model call can legitimately exceed the
        # normal fast-test activity timeout.
        "ACTIVITY_START_TO_CLOSE": "180.0",
    }
    api = w = None
    try:
        runner.terminate_scheduler(scheduler_id)
        api = runner.start_api(env=env, port=port)
        w = runner.start_worker(env=env)
        c = HarnessClient(base=f"http://127.0.0.1:{port}")

        model = config.SETTINGS.llm_model
        j = c.create_job(tenant_id="real", idempotency_key="real-llm-run",
                         job_class="short", request=request)["body"]["job_id"]
        # wait for approval gate
        # Match the job's default durable deadline. Real network calls may consume an
        # activity retry even when the bounded research loop itself is progressing.
        deadline = time.time() + 600
        while time.time() < deadline:
            s = c.get_job(j)["body"]
            if s["state"] == "WAITING_EVENT":
                break
            if s["state"] in {"FAILED", "CANCELLED", "TIMED_OUT"}:
                raise RuntimeError(
                    f"job {j} terminated before approval: "
                    f"state={s['state']}, error={s.get('error')}")
            time.sleep(0.3)
        aid = c.get_job(j)["body"].get("pending_approval_id")
        if not aid:
            raise RuntimeError(
                f"job {j} did not reach WAITING_EVENT; state={s['state']}")
        t0 = time.time()
        c.approve(j, aid)
        fin = c.wait_for_terminal(j, timeout=300)
        elapsed = time.time() - t0

        # aggregate per-call LLM stats
        stats = {"model": model, "calls": 0, "prompt_tokens": 0,
                 "completion_tokens": 0, "latency": 0.0}
        calls = []
        stats_file = DATA / "llm_stats.jsonl"
        if stats_file.exists():
            for line in stats_file.read_text().splitlines():
                rec = json.loads(line)
                calls.append(rec)
                stats["calls"] += 1
                stats["prompt_tokens"] += rec.get("prompt_tokens", 0)
                stats["completion_tokens"] += rec.get("completion_tokens", 0)
                stats["latency"] += rec.get("latency", 0.0)

        # verify the report is real model output (not the deterministic mock template)
        report_path = DATA / "reports" / f"{j}.md"
        report_text = report_path.read_text(
            encoding="utf-8") if report_path.exists() else ""
        # Real DeepSeek output must differ from the deterministic mock summary.
        mock_signature = "# Related work (simulated)"
        mock_difference = bool(
            report_text.strip()) and not report_text.startswith(mock_signature)
        real_output_confirmed = mock_difference and stats["calls"] > 0
        # "authenticated request": every per-call record must flag a successful
        # authenticated call (the adapter only constructs when a key is present).
        authenticated = bool(calls) and all(r.get("authenticated") for r in calls)
        result = {
            "scenario": "literature_summary",
            "provider": "deepseek",
            "model": model,
            "state": fin["state"],
            "publication": fin.get("publication"),
            "search": {
                "provider": env["SEARCH_PROVIDER"],
                "review_rounds": fin.get("review_search_round", 0),
                "papers_reviewed": fin.get("papers_reviewed", 0),
                "verdict": fin.get("related_work_verdict", ""),
                "reason": fin.get("related_work_reason", ""),
                "assessments": fin.get("related_work_papers", []),
                "notes": fin.get("literature_notes", []),
                "search_budget_exhausted": fin.get("search_budget_exhausted", False),
            },
            "llm": {
                "calls": stats["calls"],
                "prompt_tokens": stats["prompt_tokens"],
                "completion_tokens": stats["completion_tokens"],
                "total_tokens": stats["prompt_tokens"] + stats["completion_tokens"],
                "latency_seconds": round(stats["latency"], 3),
                "per_call": calls,
            },
            "evidence": {
                "authenticated_request": authenticated,
                "real_output_confirmed": real_output_confirmed,
                "mock_difference": mock_difference,
                "mock_signature": mock_signature.rstrip(),
            },
            "approval_to_terminal_seconds": round(elapsed, 3),
            "report_path": str(report_path),
            "report_preview": report_text[:300],
            # Cost is intentionally NOT computed: the DeepSeek API response carries no
            # cost metadata, and pricing is tier/region dependent. Token usage is
            # recorded per call so cost can be derived given a known rate.
            "cost": None,
            "cost_reason": "not computed: the DeepSeek API response carries no cost "
                           "metadata and pricing is tier/region dependent; per-call "
                           "prompt/completion tokens are recorded so cost can be "
                           "derived given a known rate",
        }
        if fin["state"] != "SUCCEEDED":
            result["error"] = fin.get("error")
        print("\n=== REAL-LLM RUN ===")
        print(json.dumps(result, indent=2))
        out = ROOT / "report" / "measurements" / "literature_summary"
        out.mkdir(parents=True, exist_ok=True)
        (out / "real_llm_results.json").write_text(json.dumps(result, indent=2))
        (out / "example_summary.md").write_text(report_text, encoding="utf-8")
        print(f"\nWrote {out / 'real_llm_results.json'}")
        return 0
    finally:
        if w:
            w.stop()
        if api:
            api.stop()
        runner.terminate_scheduler(scheduler_id)
        runner.cleanup_task_queue(task_queue)  # 0 running workflows after the run


if __name__ == "__main__":
    sys.exit(main())
