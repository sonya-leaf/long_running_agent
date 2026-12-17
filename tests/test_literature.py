import asyncio
import dataclasses

import pytest

from src import models, workflows
from src.agent import MockLLM, SearchTool, TransientError
from src.api_server import CreateJobRequest
from src.literature import execute


def test_request_field():
    assert CreateJobRequest(tenant_id="a", request="my topic").request == "my topic"


@pytest.mark.parametrize("follow_up", [False, True])
def test_literature_pipeline_and_snapshot(monkeypatch, follow_up):
    async def run():
        wf = workflows.ResearchJobWorkflow()
        wf.cfg = models.WorkflowConfig()
        wf.spec = models.JobSpec("j", "u", request="graph retrieval")
        llm = MockLLM(coverage_rate=float(follow_up))
        calls = []

        async def activity(fn, *args):
            if fn is workflows.search_step:
                _, request, queries, _ = args
                calls.append("search")
                return await SearchTool().search(request, 1, 0, queries)
            _, operation, data, _ = args
            calls.append(operation)
            return await execute(llm, operation, wf.spec.request, data)

        async def pause():
            pass

        monkeypatch.setattr(wf, "_exec", activity)
        monkeypatch.setattr(wf, "_check_boundary", lambda: None)
        monkeypatch.setattr(wf, "_step_boundary_pause", pause)
        await wf._literature_main(0)
        assert wf.phase == wf._PHASE_APPROVAL
        assert calls.count("search") == (3 if follow_up else 1)
        assert calls.count("plan_search") == 1
        assert "# Related work" in wf.report
        assert "graph retrieval" in wf.report
        assert wf.rw.verdict == ("limited" if follow_up else "ready")
        assert wf.steps_executed == len(calls)
        restored = workflows.ResearchJobWorkflow()
        restored._restore_snapshot(dataclasses.asdict(wf._snapshot_obj()))
        assert restored.literature == wf.literature
        assert restored.report == wf.report
        assert restored.phase == wf.phase

    asyncio.run(run())


def test_empty_evidence_is_a_summary_not_a_hypothesis():
    class Real:
        async def _chat(self, *args):
            raise AssertionError("empty search must not invent model evidence")

    report = asyncio.run(
        execute(
            Real(),
            "summarize_papers",
            "topic",
            {
                "notes": [],
                "papers": [],
                "reason": "No results",
                "search_budget_exhausted": True,
            },
        )
    )
    assert "No sufficiently relevant papers" in report


def test_review_rejects_fabricated_paper_ids():
    class Real:
        async def _chat(self, *args):
            return '{"action":"summarize","reason":"ok","notes":[{"id":"fake","relevant":true,"summary":"x"}]}'

    with pytest.raises(TransientError, match="exactly the supplied"):
        asyncio.run(execute(Real(), "review_papers", "topic", {"papers": []}))


@pytest.mark.parametrize(
    "citation,valid", [("p1", True), ("invented", False), ("p1, p1", False)]
)
def test_summary_citations_come_from_retrieval(citation, valid):
    class Real:
        async def _chat(self, *args):
            return f"Supported finding [{citation}]."

    data = {
        "notes": [{"id": "p1", "relevant": True}],
        "papers": [
            {
                "id": "p1",
                "title": "Paper",
                "authors": "Author",
                "source_url": "https://arxiv.org/abs/1234.56789",
            }
        ],
    }
    if valid:
        report = asyncio.run(execute(Real(), "summarize_papers", "topic", data))
        assert "https://arxiv.org/abs/1234.56789" in report
    else:
        with pytest.raises(TransientError, match="retrieved paper IDs"):
            asyncio.run(execute(Real(), "summarize_papers", "topic", data))


def test_summary_prompt_contains_exact_citation_allowlist():
    class Real:
        system = ""

        async def _chat(self, system, user):
            self.system = system
            return "Supported finding [p1]."

    llm = Real()
    data = {
        "notes": [
            {"id": "p2", "relevant": False},
            {"id": "p1", "relevant": True},
        ],
        "papers": [
            {
                "id": "p1",
                "title": "Relevant",
                "authors": "Author",
                "source_url": "https://arxiv.org/abs/1111.11111",
            },
            {
                "id": "p2",
                "title": "Irrelevant",
                "authors": "Author",
                "source_url": "https://arxiv.org/abs/2222.22222",
            },
        ],
    }

    asyncio.run(execute(llm, "summarize_papers", "topic", data))

    assert 'complete allowlist of citation IDs is ["p1"]' in llm.system
    assert "form [p1]" in llm.system
    assert "any other square-bracketed text" in llm.system
    assert "p2" not in llm.system
