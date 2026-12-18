"""Collect reproducible fixtures or live arXiv evidence."""

import asyncio
import hashlib
import io
import math
import random
import re

import httpx

from src import models
from src.config import SETTINGS

from . import PermanentError
from .transport import classify_http_error, tls_verification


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
        async with httpx.AsyncClient(
            timeout=30.0, follow_redirects=True, verify=tls_verification()
        ) as client:
            return await client.get(url, params=params)

    async def _pdf_bytes(self, url: str) -> bytes:
        limit = 16 * 1024 * 1024
        async with httpx.AsyncClient(
            timeout=30.0, follow_redirects=True, verify=tls_verification()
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
