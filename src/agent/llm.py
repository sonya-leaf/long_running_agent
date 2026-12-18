"""Language model adapters and response parsing."""

import json
import time
from typing import Protocol

import httpx

from src.config import DATA_DIR, SETTINGS

from . import PermanentError
from .transport import classify_http_error, tls_verification


class LLMClient(Protocol):
    async def _chat(self, system: str, user: str) -> str: ...


class MockLLM:
    def __init__(self, coverage_rate: float = 0.0):
        self._coverage_rate = coverage_rate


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
        async with httpx.AsyncClient(
            timeout=120.0, verify=tls_verification()
        ) as client:
            return await client.post(url, headers=headers, json=json)

    async def _chat(self, system: str, user: str) -> str:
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
        except Exception as e:
            # Network errors, 408/429, and 5xx are retried; other 4xx are permanent.
            raise classify_http_error(e)(f"llm api error: {e}") from e
        data = r.json()
        latency = time.perf_counter() - t0
        usage = data.get("usage") or {}
        prompt_tokens = usage.get("prompt_tokens", 0)
        completion_tokens = usage.get("completion_tokens", 0)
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
