import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from src.agent import PermanentError, TransientError, llm
from src.agent.search import ArxivSearchTool, SearchTool
from src.agent.transport import classify_http_error
from src.config import SETTINGS


def test_pdf_budget_includes_separators_and_skips_empty_pages(monkeypatch):
    pages = [
        SimpleNamespace(extract_text=lambda value=text: value)
        for text in ("ab", None, "cdef")
    ]

    monkeypatch.setattr("pypdf.PdfReader", lambda _: SimpleNamespace(pages=pages))
    monkeypatch.setattr(ArxivSearchTool, "MAX_PAPER_TEXT_CHARS", 5)

    assert ArxivSearchTool._extract_pdf_text(b"") == "ab\ncd"


def _http_status_error(code: int):
    req = httpx.Request("GET", "http://example.com")

    resp = httpx.Response(code, request=req)

    return httpx.HTTPStatusError(f"status {code}", request=req, response=resp)


def test_classify_http_error_matrix():
    assert classify_http_error(_http_status_error(400)) is PermanentError
    assert classify_http_error(_http_status_error(401)) is PermanentError
    assert classify_http_error(_http_status_error(403)) is PermanentError
    assert classify_http_error(_http_status_error(404)) is PermanentError
    assert classify_http_error(_http_status_error(408)) is TransientError
    assert classify_http_error(_http_status_error(429)) is TransientError
    assert classify_http_error(_http_status_error(500)) is TransientError
    assert classify_http_error(_http_status_error(503)) is TransientError
    assert classify_http_error(httpx.ConnectError("refused")) is TransientError
    assert classify_http_error(httpx.TimeoutException("timed out")) is TransientError
    assert classify_http_error(httpx.NetworkError("down")) is TransientError


def test_real_llm_error_classification_mocked(monkeypatch):
    monkeypatch.setattr(llm, "SETTINGS", replace(SETTINGS, llm_api_key="test-key"))

    provider = llm.OpenAILLM()

    async def _mocked_post(url, headers, json, *, status=200, exc=None):
        if exc is not None:
            raise exc

        return httpx.Response(
            status,
            request=httpx.Request("POST", url),
            json={"choices": [{"message": {"content": "{}"}}], "usage": {}},
        )

    async def _run(code, exc=None):
        monkeypatch.setattr(
            provider,
            "_post",
            lambda *a, **k: _mocked_post(*a, **k, status=code, exc=exc),
        )

        try:
            await provider.chat("sys", "user")

            return None

        except Exception as e:
            return type(e)

    assert asyncio.run(_run(429)) is TransientError
    assert asyncio.run(_run(500)) is TransientError
    assert asyncio.run(_run(503)) is TransientError
    assert asyncio.run(_run(400)) is PermanentError
    assert asyncio.run(_run(401)) is PermanentError
    assert asyncio.run(_run(403)) is PermanentError
    assert asyncio.run(_run(404)) is PermanentError
    assert asyncio.run(_run(200, exc=httpx.ConnectError("refused"))) is TransientError


def test_real_search_error_classification_mocked(monkeypatch):
    tool = ArxivSearchTool(rate_limit_seconds=0)

    async def _mocked_get(url, params, *, status=200, exc=None):
        if exc is not None:
            raise exc

        return httpx.Response(status, request=httpx.Request("GET", url))

    async def _run(exc=None, status=200):
        monkeypatch.setattr(
            tool, "_get", lambda *a, **k: _mocked_get(*a, **k, status=status, exc=exc)
        )

        try:
            await tool.search("hello world topic", 1, 0.0)

            return None

        except Exception as e:
            return type(e)

    assert asyncio.run(_run(exc=httpx.ConnectError("refused"))) is TransientError
    assert asyncio.run(_run(exc=httpx.TimeoutException("slow"))) is TransientError
    assert asyncio.run(_run(status=429)) is TransientError
    assert asyncio.run(_run(status=500)) is TransientError
    assert asyncio.run(_run(status=403)) is PermanentError
    assert asyncio.run(_run(status=404)) is PermanentError


def test_search_tool_followup_queries_expand_evidence():
    tool = SearchTool()
    request = "test topic"

    first = asyncio.run(tool.search(request, 7, 0.0))
    followup = asyncio.run(tool.search(request, 7, 0.0, ["targeted mechanism query"]))

    assert first and followup
    assert {p.id for p in first}.isdisjoint({p.id for p in followup})


def test_no_implicit_insecure_tls_retry(monkeypatch):
    calls = []

    async def fail(self, url, **kwargs):
        calls.append(url)

        raise httpx.ConnectError("untrusted certificate")

    monkeypatch.setattr(httpx.AsyncClient, "post", fail)
    monkeypatch.setattr(llm, "SETTINGS", replace(SETTINGS, llm_api_key="test-key"))

    with pytest.raises(TransientError):
        asyncio.run(llm.OpenAILLM().chat("system", "question"))

    assert len(calls) == 1


@pytest.mark.parametrize(
    "payload",
    [
        {"choices": []},
        {"choices": [{"message": {"content": " "}}]},
        {"choices": [{"message": {"content": None}}]},
        {"choices": [{"message": {"content": "ok"}}], "usage": {"prompt_tokens": -1}},
    ],
)
def test_bad_model_response_is_retryable(monkeypatch, payload):
    monkeypatch.setattr(llm, "SETTINGS", replace(SETTINGS, llm_api_key="test-key"))

    provider = llm.OpenAILLM()
    response = httpx.Response(
        200, request=httpx.Request("POST", "https://example.org"), json=payload
    )

    monkeypatch.setattr(provider, "_post", AsyncMock(return_value=response))

    with pytest.raises(TransientError):
        asyncio.run(provider.chat("system", "question"))


def test_usage_log_omits_url_credentials_and_parameters(monkeypatch, tmp_path):
    monkeypatch.setattr(llm, "DATA_DIR", tmp_path)
    llm.OpenAILLM._log_call(
        "model", "https://name:secret@example.org/v1?key=value", 2, 1, 0.1
    )

    record = json.loads((tmp_path / "llm_stats.jsonl").read_text())

    assert record["base_url"] == "https://example.org"
