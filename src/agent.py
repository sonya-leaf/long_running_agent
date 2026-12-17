import asyncio
import hashlib
import io
import math
import random
import re
import ssl
import time
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Protocol

from . import models
from .config import DATA_DIR, SETTINGS


class TransientError(Exception):
    pass


class PermanentError(Exception):
    pass


# HTTP statuses that are reliably transient (rate limiting) and must be retried.
_TRANSIENT_HTTP_STATUSES = {408, 429}


def classify_http_error(exc: Exception) -> type:
    """Classify a real-API error as retryable or permanent.

    Network/transport failures (timeouts, connection errors,
    DNS), HTTP 408/429 (rate limits) and any 5xx are TRANSIENT and retried; any other
    4xx (400/401/403/404/...) is PERMANENT and never retried. The returned type is
    TransientError or PermanentError; the workflow retry policy treats PermanentError
    as non-retryable, so a permanent 4xx exhausts exactly once."""
    import httpx

    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        if code in _TRANSIENT_HTTP_STATUSES or 500 <= code < 600:
            return TransientError
        return PermanentError
    if isinstance(exc, httpx.TransportError):
        return TransientError
    # Unknown/unexpected error: treat as transient so a transient glitch is retried;
    # if it is actually permanent, retries exhaust and the job fails cleanly.
    return TransientError


def _tls_verification() -> bool | ssl.SSLContext:
    """Opt into pre-3.13 certificate profile rules for a trusted legacy CA."""
    if not SETTINGS.legacy_ca_compatibility:
        return True
    context = ssl.create_default_context()
    context.verify_flags &= ~ssl.VERIFY_X509_STRICT
    return context


class LLMClient(Protocol):
    async def _chat(self, system: str, user: str) -> str: ...


class MockLLM:
    def __init__(self, coverage_rate: float = 0.0):
        self._coverage_rate = coverage_rate


class SearchTool:
    """Deterministic fixtures for inspecting the approval workflow."""

    EXAMPLES = (
        ("Study design", "Compares two approaches on the same set of examples."),
        (
            "Error analysis",
            "Groups failed cases by topic and reviews the most frequent errors.",
        ),
        (
            "Robustness",
            "Repeats the evaluation with a smaller and more diverse sample.",
        ),
    )

    async def search(
        self, request: str, seed: int, delay: float, queries: list[str] | None = None
    ) -> list:
        await asyncio.sleep(delay)
        query_list = queries or [request]
        papers = []
        for q_index, query in enumerate(query_list):
            rng = random.Random(f"{seed}:search:{request}:{query}")
            n = 2 + rng.randrange(2)
            query_id = hashlib.sha256(query.encode()).hexdigest()[:8]
            for i in range(n):
                papers.append(
                    models.Paper(
                        id=f"{seed}-{query_id}-p{i}",
                        title=self.EXAMPLES[i][0],
                        authors=f"Demo group {q_index + 1}",
                        claim=self.EXAMPLES[i][1],
                    )
                )
        return papers


class ArxivSearchTool:
    API = "https://export.arxiv.org/api/query"
    MAX_PAPER_TEXT_CHARS = 20_000
    MAX_PDF_PAGES = 30

    def __init__(self, max_results: int = 5, rate_limit_seconds: float = 3.0):
        self.max_results = max_results
        self.rate_limit_seconds = rate_limit_seconds
        self._last_api_request = 0.0
        self._rate_lock = asyncio.Lock()

    async def _get(self, url, params=None):
        import httpx

        async with httpx.AsyncClient(
            timeout=30.0, follow_redirects=True, verify=_tls_verification()
        ) as client:
            return await client.get(url, params=params)

    async def _pdf_bytes(self, url: str) -> bytes:
        import httpx

        limit = 16 * 1024 * 1024
        async with httpx.AsyncClient(
            timeout=30.0, follow_redirects=True, verify=_tls_verification()
        ) as client:
            async with client.stream("GET", url) as response:
                response.raise_for_status()
                content = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(content) + len(chunk) > limit:
                        raise ValueError("arXiv PDF exceeds 16 MiB")
                    content.extend(chunk)
                return bytes(content)

    @staticmethod
    def _safe_query(query: str) -> str:
        # Natural-language reviewer queries often contain glue words and long
        # descriptions. Requiring every one of them produced empty result sets.
        stop = {
            "about",
            "after",
            "against",
            "among",
            "and",
            "are",
            "for",
            "from",
            "into",
            "novel",
            "paper",
            "papers",
            "search",
            "study",
            "that",
            "the",
            "their",
            "this",
            "under",
            "using",
            "with",
        }
        terms = [
            t
            for t in re.findall(r"[A-Za-z0-9][A-Za-z0-9._-]*", query.lower())
            if len(t) > 2 and t not in stop
        ][:4]
        return " AND ".join(f"all:{term}" for term in terms)

    async def _respect_api_rate_limit(self) -> None:
        # arXiv asks clients not to issue rapid consecutive API requests. Keep the
        # limiter on the long-lived tool instance so it also covers workflow rounds.
        now = asyncio.get_running_loop().time()
        wait = self.rate_limit_seconds - (now - self._last_api_request)
        if wait > 0:
            await asyncio.sleep(wait)
        self._last_api_request = asyncio.get_running_loop().time()

    async def search(
        self, request: str, seed: int, delay: float, queries: list[str] | None = None
    ) -> list:
        if delay:
            await asyncio.sleep(delay)
        query_list = queries or [request]
        papers: dict[str, models.Paper] = {}
        per_query = max(1, math.ceil(self.max_results / len(query_list)))
        warning = ""
        for raw_query in query_list:
            q = self._safe_query(raw_query)
            if not q:
                continue
            params = {
                "search_query": q,
                "max_results": per_query,
                "sortBy": "relevance",
            }
            try:
                async with self._rate_lock:
                    await self._respect_api_rate_limit()
                    try:
                        resp = await self._get(self.API, params)
                        resp.raise_for_status()
                    finally:
                        self._last_api_request = asyncio.get_running_loop().time()
            except Exception as exc:
                error = classify_http_error(exc)
                status = getattr(getattr(exc, "response", None), "status_code", None)
                detail = f"HTTP {status}" if status else type(exc).__name__
                if status == 429 and self.rate_limit_seconds:
                    self._last_api_request += 15
                if error is PermanentError or not papers:
                    raise error(f"arXiv search failed ({detail})") from exc
                # Preserve usable results without silently claiming full coverage.
                warning = (
                    f"Search stopped early after a temporary arXiv error ({detail})."
                )
                break
            for paper in self._parse(resp.text):
                papers.setdefault(paper.id, paper)
        selected = list(papers.values())[: self.max_results]
        # Arxiv's Atom feed contains only abstracts. Fetch the PDF text explicitly so
        # the reviewer can derive evidence attributes rather than guessing them from
        # search metadata. A per-paper failure degrades honestly to abstract-only.
        for paper in selected:
            paper.retrieval_warning = warning
            await self._attach_pdf_text(paper)
        return selected

    async def _attach_pdf_text(self, paper: models.Paper) -> None:
        if not paper.source_url:
            paper.text_source = "abstract_only"
            return
        try:
            content = await self._pdf_bytes(paper.source_url)
            paper.paper_text = await asyncio.to_thread(self._extract_pdf_text, content)
            paper.text_source = "arxiv_pdf" if paper.paper_text else "abstract_only"
        except Exception:
            # Search results remain useful even when a particular PDF cannot be read;
            # the reviewer sees text_source=abstract_only and must lower confidence.
            paper.paper_text = ""
            paper.text_source = "abstract_only"

    @classmethod
    def _extract_pdf_text(cls, content: bytes) -> str:
        from pypdf import PdfReader

        reader = PdfReader(io.BytesIO(content))
        chunks = []
        size = 0
        for page in reader.pages[: cls.MAX_PDF_PAGES]:
            text = page.extract_text() or ""
            if not text:
                continue
            remaining = cls.MAX_PAPER_TEXT_CHARS - size
            if remaining <= 0:
                break
            chunks.append(text[:remaining])
            size += len(chunks[-1])
        # Some PDFs contain malformed UTF-16 mappings and pypdf can surface lone
        # surrogate code points. Replace them at the ingestion boundary so the JSON
        # request is always valid UTF-8 while preserving the rest of the text.
        return "\n".join(chunks).encode("utf-8", errors="replace").decode("utf-8")

    def _parse(self, xml_text: str) -> list:
        import xml.etree.ElementTree as ET

        ns = {
            "atom": "http://www.w3.org/2005/Atom",
            "arxiv": "http://arxiv.org/schemas/atom",
        }
        root = ET.fromstring(xml_text)
        papers = []
        for entry in root.findall("atom:entry", ns):
            eid = (entry.findtext("atom:id", default="", namespaces=ns) or "").split(
                "/abs/"
            )[-1]
            title = " ".join(
                (entry.findtext("atom:title", default="", namespaces=ns) or "").split()
            )
            summary = " ".join(
                (
                    entry.findtext("atom:summary", default="", namespaces=ns) or ""
                ).split()
            )
            authors = ", ".join(
                a.findtext("atom:name", default="", namespaces=ns)
                for a in entry.findall("atom:author", ns)
            )
            if not re.fullmatch(r"[a-zA-Z0-9.-]+(?:/\d+)?(?:v\d+)?", eid):
                continue
            pdf_url = f"https://arxiv.org/pdf/{eid}"
            papers.append(
                models.Paper(
                    id=eid,
                    title=title or "untitled",
                    authors=authors or "unknown",
                    claim=summary,
                    source_url=pdf_url,
                    text_source="pending_pdf",
                )
            )
        return papers


def build_search_tool():
    if SETTINGS.search_provider == "arxiv":
        return ArxivSearchTool(max_results=SETTINGS.arxiv_max_results)
    return SearchTool()


class ReportStore:
    def __init__(self, base: Path = DATA_DIR / "reports"):
        self.base = base
        self.base.mkdir(parents=True, exist_ok=True)

    def save(self, job_id: str, content: str) -> str:
        path = self.base / f"{job_id}.md"
        # A retry cannot expose half-written Markdown to another reader.
        with NamedTemporaryFile(
            dir=self.base, mode="w", encoding="utf-8", delete=False
        ) as tmp:
            tmp.write(content)
        Path(tmp.name).replace(path)
        return str(path)


class PublicationService:
    def __init__(self, store=None, simulate_lost_ack: bool = False):
        # store: a durable store with .publish(publication_id, content, created_at)
        # enforcing UNIQUE(publication_id) (e.g. src.registry.JobRegistry).
        self._store = store
        self._simulate_lost_ack = simulate_lost_ack

    async def publish(self, publication_id: str, content: str, delay: float) -> dict:
        await asyncio.sleep(delay)
        if self._store is None:
            raise PermanentError("publication store not configured")
        rec = self._store.publish(publication_id, content, time.time())
        # Simulate "the ack was lost": raise transient only on the attempt that
        # actually committed (rec["duplicate"] == False). A retry sees the
        # durable duplicate and succeeds without re-raising.
        if self._simulate_lost_ack and not rec["duplicate"]:
            raise TransientError(
                "publication committed but acknowledgment lost (simulated)"
            )
        return {
            "publication_id": publication_id,
            "duplicate": rec["duplicate"],
            "created_at": rec["created_at"],
        }


class OpenAILLM:
    def __init__(
        self, model: str = "deepseek-chat", base_url: str = "https://api.deepseek.com"
    ):
        self.model = model
        self._base = base_url.rstrip("/")
        self._key = SETTINGS.llm_api_key
        if not self._key:
            raise PermanentError("no LLM API key set (LLM_API_KEY in .env)")
        self.stats = {
            "calls": 0,
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "latency": 0.0,
        }

    async def _post(self, url, headers, json):
        import httpx

        async with httpx.AsyncClient(
            timeout=120.0, verify=_tls_verification()
        ) as client:
            return await client.post(url, headers=headers, json=json)

    async def _chat(self, system: str, user: str) -> str:
        import time as _time

        t0 = _time.perf_counter()
        try:
            r = await self._post(
                f"{self._base}/chat/completions",
                headers={"Authorization": f"Bearer {self._key}"},
                json={
                    "model": self.model,
                    "max_tokens": 4096,
                    "messages": [
                        {"role": "system", "content": system},
                        {"role": "user", "content": user},
                    ],
                },
            )
            r.raise_for_status()
        except Exception as e:
            # Network errors, 408/429, and 5xx are retried; other 4xx are permanent.
            raise classify_http_error(e)(f"llm api error: {e}") from e
        data = r.json()
        self.stats["calls"] += 1
        latency = _time.perf_counter() - t0
        self.stats["latency"] += latency
        usage = data.get("usage") or {}
        prompt_tokens = usage.get("prompt_tokens", 0)
        completion_tokens = usage.get("completion_tokens", 0)
        self.stats["prompt_tokens"] += prompt_tokens
        self.stats["completion_tokens"] += completion_tokens
        self._log_call(
            self.model, self._base, prompt_tokens, completion_tokens, latency
        )
        return data["choices"][0]["message"]["content"]

    @staticmethod
    def _log_call(
        model: str,
        base_url: str,
        prompt_tokens: int,
        completion_tokens: int,
        latency: float,
    ) -> None:
        # Per-call evidence for the real-model experiment.
        import json

        try:
            DATA_DIR.mkdir(parents=True, exist_ok=True)
            with open(DATA_DIR / "llm_stats.jsonl", "a", encoding="utf-8") as f:
                f.write(
                    json.dumps(
                        {
                            "provider": "deepseek",
                            "base_url": base_url,
                            "model": model,
                            "authenticated": True,
                            "prompt_tokens": prompt_tokens,
                            "completion_tokens": completion_tokens,
                            "latency": round(latency, 3),
                        }
                    )
                    + "\n"
                )
        except Exception:
            pass


def extract_json(text: str) -> str:
    start, end = text.find("{"), text.rfind("}")
    if start != -1 and end != -1 and end > start:
        return text[start : end + 1]
    return text


def build_llm(coverage_rate: float = 0.0) -> OpenAILLM | MockLLM:
    if SETTINGS.llm_provider == "deepseek":
        return OpenAILLM(model=SETTINGS.llm_model, base_url=SETTINGS.llm_base_url)
    return MockLLM(coverage_rate=coverage_rate)
