import asyncio
import ssl
from dataclasses import replace

import httpx
import pytest

from src.agent import PermanentError, TransientError, llm, transport
from src.agent.search import ArxivSearchTool, SearchTool
from src.agent.transport import classify_http_error
from src.config import SETTINGS


def _http_status_error(code: int):
    req = httpx.Request("GET", "http://example.com")
    resp = httpx.Response(code, request=req)
    return httpx.HTTPStatusError(f"status {code}", request=req, response=resp)


def test_classify_http_error_matrix():
    """Network errors, 408, 429 and 5xx retry; other 4xx errors do not."""

    assert classify_http_error(_http_status_error(400)) is PermanentError
    assert classify_http_error(_http_status_error(401)) is PermanentError
    assert classify_http_error(_http_status_error(403)) is PermanentError
    assert classify_http_error(_http_status_error(404)) is PermanentError
    # rate limiting + server errors -> retry
    assert classify_http_error(_http_status_error(408)) is TransientError
    assert classify_http_error(_http_status_error(429)) is TransientError
    assert classify_http_error(_http_status_error(500)) is TransientError
    assert classify_http_error(_http_status_error(503)) is TransientError
    # network / transport failures -> retry
    assert classify_http_error(httpx.ConnectError("refused")) is TransientError
    assert classify_http_error(httpx.TimeoutException("timed out")) is TransientError
    assert classify_http_error(httpx.NetworkError("down")) is TransientError


def test_real_llm_error_classification_mocked(monkeypatch):
    """A real-API 429/5xx on the LLM path surfaces as a RETRYABLE TransientError; a
    400/401/403/404 surfaces as a PERMANENT (non-retryable) error, using mocked HTTP
    responses (no real network)."""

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
            await provider._chat("sys", "user")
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
    """Network/transport failures on the arxiv search path are TRANSIENT (retried);
    a 4xx is PERMANENT (no retry), via mocked HTTP."""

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
        asyncio.run(llm.OpenAILLM()._chat("system", "question"))
    assert len(calls) == 1


def test_legacy_ca_support_keeps_host_and_chain_checks(monkeypatch):
    monkeypatch.setattr(
        transport, "SETTINGS", replace(SETTINGS, legacy_ca_compatibility=True)
    )
    context = transport.tls_verification()
    assert context.check_hostname
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert not context.verify_flags & ssl.VERIFY_X509_STRICT
