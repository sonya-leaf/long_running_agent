import json
import logging
import time
from typing import Protocol
from urllib.parse import urlsplit

import httpx

from src.config import DATA_DIR, SETTINGS

from . import PermanentError, TransientError
from .transport import classify_http_error

logger = logging.getLogger(__name__)


class LLMClient(Protocol):
    async def chat(self, system: str, user: str) -> str: ...


class MockLLM:
    def __init__(self, force_follow_up_search: bool = False):
        self.force_follow_up_search = force_follow_up_search


class OpenAILLM:
    def __init__(
        self, model: str = "deepseek-chat", base_url: str = "https://api.deepseek.com"
    ):
        self.model = model
        self._base = base_url.rstrip("/")
        self._key = SETTINGS.llm_api_key

        if not self._key:
            raise PermanentError("no LLM API key set (LLM_API_KEY in .env)")

    async def _post(self, url, headers, json):
        async with httpx.AsyncClient(timeout=120.0) as client:
            return await client.post(url, headers=headers, json=json)

    async def chat(self, system: str, user: str) -> str:
        t0 = time.perf_counter()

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
        except httpx.HTTPError as exc:
            # Keep credentials and response bodies out of workflow history.
            status = getattr(getattr(exc, "response", None), "status_code", None)

            detail = f"HTTP {status}" if status else type(exc).__name__

            raise classify_http_error(exc)(f"Model request failed ({detail})") from None

        try:
            data = r.json()

            choice = data["choices"][0]

            text = choice["message"]["content"]
            usage = data.get("usage") or {}

            prompt_tokens = usage.get("prompt_tokens", 0)
            completion_tokens = usage.get("completion_tokens", 0)
        except (ValueError, KeyError, TypeError, IndexError, AttributeError):
            raise TransientError("Malformed model response") from None

        if not isinstance(text, str) or not text.strip():
            raise TransientError("Empty model response")

        if any(type(n) is not int or n < 0 for n in (prompt_tokens, completion_tokens)):
            raise TransientError("Invalid model token counts")

        latency = time.perf_counter() - t0

        self._log_call(
            self.model, self._base, prompt_tokens, completion_tokens, latency
        )

        if choice.get("finish_reason") == "length":
            raise TransientError("Model output reached the token limit")

        return text

    @staticmethod
    def _log_call(
        model: str,
        base_url: str,
        prompt_tokens: int,
        completion_tokens: int,
        latency: float,
    ) -> None:
        url = urlsplit(base_url)

        try:
            DATA_DIR.mkdir(parents=True, exist_ok=True)

            with open(DATA_DIR / "llm_stats.jsonl", "a", encoding="utf-8") as f:
                f.write(
                    json.dumps(
                        {
                            "provider": "deepseek",
                            "base_url": f"{url.scheme}://{url.hostname}",
                            "model": model,
                            "authenticated": True,
                            "prompt_tokens": prompt_tokens,
                            "completion_tokens": completion_tokens,
                            "latency": round(latency, 3),
                        }
                    )
                    + "\n"
                )
        except OSError:
            logger.exception("Could not record model usage")


def parse_object(text: str) -> dict:
    """Accept an object or a single fenced JSON block from the model."""

    content = text.strip()

    if content.startswith("```") and content.endswith("```"):
        language, _, body = content[3:-3].partition("\n")

        if language.strip().lower() in ("", "json"):
            content = body

    try:
        result = json.loads(content)
    except json.JSONDecodeError:
        raise TransientError("Model returned invalid JSON") from None

    if not isinstance(result, dict):
        raise TransientError("Expected a JSON object from the model")

    return result


def build_llm(force_follow_up_search: bool = False) -> OpenAILLM | MockLLM:
    if SETTINGS.llm_provider == "deepseek":
        return OpenAILLM(model=SETTINGS.llm_model, base_url=SETTINGS.llm_base_url)

    return MockLLM(force_follow_up_search=force_follow_up_search)
