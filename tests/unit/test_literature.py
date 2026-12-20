import asyncio
import dataclasses
import json
from unittest.mock import AsyncMock

import pytest

from src import models
from src.agent import TransientError
from src.agent.literature import execute
from src.agent.llm import MockLLM
from src.agent.search import SearchTool
from src.api.schemas import CreateJobRequest
from src.orchestration.activities import Activities
from src.orchestration.job import ResearchJobWorkflow


def test_request_field():
    assert CreateJobRequest(tenant_id="a", request="my topic").request == "my topic"


@pytest.mark.parametrize("response", ["[]", "null", "{", "text {} text"])
def test_malformed_plan_is_retryable(response):
    client = AsyncMock()

    client.chat.return_value = response

    with pytest.raises(TransientError, match="JSON"):
        asyncio.run(execute(client, "plan_search", "question", {}))


def test_fenced_plan_uses_one_initial_query():
    client = AsyncMock()

    client.chat.return_value = '```json\n{"queries":["first", "extra"]}\n```'
    plan = asyncio.run(execute(client, "plan_search", "question", {}))

    assert plan == {"request": "question", "queries": ["first"]}


def test_review_only_persists_validated_fields():
    client = AsyncMock()
    note = {"id": "p1", "summary": "Evidence", "relevant": True}

    client.chat.return_value = json.dumps(
        {
            "action": "search_more",
            "reason": "Missing a baseline",
            "notes": [{**note, "extra": "discard"}],
            "request": "untrusted override",
            "queries": [" baseline ", "baseline", "other"],
        }
    )
    data = {"papers": [{"id": "p1"}]}

    review = asyncio.run(execute(client, "review_papers", "topic", data))

    assert "request" not in review
    assert review["notes"] == [note]
    assert review["queries"] == ["baseline", "other"]


def test_summary_must_cite_each_relevant_paper_in_the_body():
    client = AsyncMock()

    client.chat.return_value = "Only one source [p1]."
    data = {
        "notes": [{"id": key, "relevant": True} for key in ["p1", "p2"]],
        "papers": [{"id": "p1"}, {"id": "p2"}],
    }

    with pytest.raises(TransientError, match="retrieved paper IDs"):
        asyncio.run(execute(client, "summarize_papers", "topic", data))


@pytest.mark.parametrize("follow_up", [False, True])
def test_literature_pipeline_and_snapshot(monkeypatch, follow_up):
    async def run():
        wf = ResearchJobWorkflow(models.JobSpec("j", "u", request="graph retrieval"))
        llm = MockLLM(force_follow_up_search=follow_up)
        calls = []

        async def activity(fn, *args):
            if fn is Activities.search_step:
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
        assert wf.literature["search_budget_exhausted"] is follow_up
        assert wf.steps_executed == len(calls)

        snapshot = dataclasses.asdict(wf._snapshot_obj())
        restored = ResearchJobWorkflow({**snapshot, "__job_snapshot": True})

        assert restored.literature == wf.literature
        assert restored.report == wf.report
        assert restored.phase == wf.phase

    asyncio.run(run())


def test_empty_evidence_is_a_summary_not_a_hypothesis():
    class Real:
        async def chat(self, *args):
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
        async def chat(self, *args):
            return (
                '{"action":"summarize","reason":"ok",'
                '"notes":[{"id":"fake","relevant":true,"summary":"x"}]}'
            )

    with pytest.raises(TransientError, match="exactly the supplied"):
        asyncio.run(execute(Real(), "review_papers", "topic", {"papers": []}))


@pytest.mark.parametrize(
    "citation,valid", [("p1", True), ("invented", False), ("p1, p1", False)]
)
def test_summary_citations_come_from_retrieval(citation, valid):
    class Real:
        async def chat(self, *args):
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


def test_reference_labels_use_retrieval_metadata():
    client = AsyncMock()

    client.chat.return_value = "Two sources [p1] [p2]."
    papers = [
        {
            "id": key,
            "title": "Title",
            "authors": "Author",
            "text_source": source,
            "source_url": f"https://arxiv.org/pdf/{key}",
        }
        for key, source in [("p1", "arxiv_pdf"), ("p2", "abstract_only")]
    ]

    data = {
        "papers": papers,
        "notes": [{"id": p["id"], "relevant": True} for p in papers],
    }

    report = asyncio.run(execute(client, "summarize_papers", "topic", data))

    assert "PDF excerpt. https://arxiv.org/pdf/p1" in report
    assert "Abstract only. https://arxiv.org/pdf/p2" in report


def test_summary_prompt_contains_exact_citation_allowlist():
    class Real:
        system = ""

        async def chat(self, system, user):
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


@pytest.mark.parametrize("code", [429, 503, 401])
def test_partial_search_keeps_evidence_only_on_transient_error(monkeypatch, code):
    import httpx

    from src.agent import PermanentError
    from src.agent.search import ArxivSearchTool

    xml = """<feed xmlns="http://www.w3.org/2005/Atom">
      <entry><id>https://arxiv.org/abs/1234.56789v1</id><title>Paper</title></entry>
    </feed>"""
    tool = ArxivSearchTool(rate_limit_seconds=0)
    codes = iter([200, code])

    async def get(url, params):
        return httpx.Response(next(codes), text=xml, request=httpx.Request("GET", url))

    async def abstract_only(paper):
        paper.text_source = "abstract_only"

    monkeypatch.setattr(tool, "_get", get)
    monkeypatch.setattr(tool, "_attach_pdf_text", abstract_only)

    search = tool.search("topic", 1, 0, ["initial", "followup", "unused"])

    if code == 401:
        with pytest.raises(PermanentError, match="HTTP 401"):
            asyncio.run(search)
    else:
        papers = asyncio.run(search)

        assert len(papers) == 1
        assert papers[0].id == "1234.56789v1"
        assert f"HTTP {code}" in papers[0].retrieval_warning
