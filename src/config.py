import math
import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent

load_dotenv(ROOT / ".env")

FORCE_MOCK = os.getenv("HARNESS_FORCE_MOCK", "").strip().lower() in {"1", "true", "yes"}

DATA_DIR = Path(os.environ.get("HARNESS_DATA_DIR", ROOT / "data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
REGISTRY_DB = DATA_DIR / "registry.db"


@dataclass(frozen=True)
class TemporalConfig:
    host: str = os.environ.get("TEMPORAL_HOST", "localhost:7233")
    namespace: str = os.environ.get("TEMPORAL_NAMESPACE", "default")
    task_queue: str = os.environ.get("TEMPORAL_TASK_QUEUE", "research-agent")
    scheduler_workflow_id: str = os.environ.get(
        "SCHEDULER_WORKFLOW_ID", "scheduler-literature"
    )


@dataclass(frozen=True)
class Limits:
    max_concurrency: int = int(os.environ.get("MAX_CONCURRENCY", "4"))
    max_per_user: int = int(os.environ.get("MAX_PER_USER", "2"))
    queue_limit: int = int(os.environ.get("QUEUE_LIMIT", "40"))
    default_deadline_seconds: int = int(
        os.environ.get("DEFAULT_DEADLINE_SECONDS", "600")
    )
    max_steps: int = int(os.environ.get("MAX_STEPS", "40"))


@dataclass(frozen=True)
class Retry:
    max_attempts: int = int(os.environ.get("ACTIVITY_MAX_ATTEMPTS", "3"))
    initial_interval: float = float(os.environ.get("ACTIVITY_INITIAL_INTERVAL", "1.0"))
    backoff: float = 2.0
    maximum_interval: float = float(os.environ.get("ACTIVITY_MAX_INTERVAL", "10.0"))
    start_to_close_timeout: float = float(
        os.environ.get("ACTIVITY_START_TO_CLOSE", "60.0")
    )
    non_retryable_error_types: tuple = ("PermanentError",)


@dataclass(frozen=True)
class AgentDefaults:
    delay_short_max: float = float(os.environ.get("DELAY_SHORT_MAX", "0.4"))
    delay_long_max: float = float(os.environ.get("DELAY_LONG_MAX", "3.0"))
    publish_delay_max: float = float(os.environ.get("PUBLISH_DELAY_MAX", "0.0"))
    step_boundary_delay_seconds: float = float(
        os.environ.get("STEP_BOUNDARY_DELAY_SECONDS", "0")
    )
    max_events_per_job: int = int(os.environ.get("MAX_EVENTS_PER_JOB", "1000"))
    review_search_max_rounds: int = int(os.environ.get("REVIEW_SEARCH_MAX_ROUNDS", "2"))
    review_search_max_queries: int = int(
        os.environ.get("REVIEW_SEARCH_MAX_QUERIES", "3")
    )


@dataclass(frozen=True)
class Settings:
    temporal: TemporalConfig = TemporalConfig()
    limits: Limits = Limits()
    retry: Retry = Retry()
    agent: AgentDefaults = AgentDefaults()
    api_port: int = int(os.environ.get("HARNESS_API_PORT", "8000"))
    llm_provider: str = "mock" if FORCE_MOCK else os.getenv("LLM_PROVIDER", "mock")
    llm_base_url: str = os.environ.get("LLM_BASE_URL", "https://api.deepseek.com")
    llm_api_key: str = field(default=os.environ.get("LLM_API_KEY", ""), repr=False)
    llm_model: str = os.environ.get("LLM_MODEL", "deepseek-chat")
    search_provider: str = (
        "mock" if FORCE_MOCK else os.environ.get("SEARCH_PROVIDER", "mock")
    )
    arxiv_max_results: int = int(os.environ.get("ARXIV_MAX_RESULTS", "5"))

    def __post_init__(self):
        for name, value in {
            **vars(self.limits),
            "max_attempts": self.retry.max_attempts,
            "initial_interval": self.retry.initial_interval,
            "maximum_interval": self.retry.maximum_interval,
            "start_to_close_timeout": self.retry.start_to_close_timeout,
            "max_events_per_job": self.agent.max_events_per_job,
            "review_search_max_queries": self.agent.review_search_max_queries,
            "arxiv_max_results": self.arxiv_max_results,
        }.items():
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be positive and finite")

        for name in (
            "delay_short_max",
            "delay_long_max",
            "publish_delay_max",
            "step_boundary_delay_seconds",
            "review_search_max_rounds",
        ):
            value = getattr(self.agent, name)

            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be nonnegative and finite")

        if self.retry.initial_interval > self.retry.maximum_interval:
            raise ValueError("initial_interval must not exceed maximum_interval")

        if self.llm_provider not in {"mock", "deepseek"}:
            raise ValueError("LLM_PROVIDER must be mock or deepseek")

        if self.search_provider not in {"mock", "arxiv"}:
            raise ValueError("SEARCH_PROVIDER must be mock or arxiv")


SETTINGS = Settings()
