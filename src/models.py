from dataclasses import dataclass, field, fields, is_dataclass
from enum import StrEnum
from typing import Optional


class JobState(StrEnum):
    QUEUED = "QUEUED"  # accepted, waiting for a scheduler slot
    RUNNING = "RUNNING"  # step execution in progress
    WAITING_EVENT = "WAITING_EVENT"  # awaiting external approval
    SUCCEEDED = "SUCCEEDED"  # terminal, report published
    FAILED = "FAILED"  # terminal, permanent error / rejected
    CANCELLED = "CANCELLED"  # terminal, cancelled by user
    TIMED_OUT = "TIMED_OUT"  # terminal, deadline exceeded


# Admission rejection is tracked separately from the execution state machine:
# a rejected job never becomes a workflow and never runs.
REJECTED_STATE = "REJECTED"

TERMINAL_STATES = {
    JobState.SUCCEEDED,
    JobState.FAILED,
    JobState.CANCELLED,
    JobState.TIMED_OUT,
}
CLOSED_STATES = frozenset(TERMINAL_STATES | {REJECTED_STATE})


def as_obj(value, cls):
    if value is None:
        return None
    if isinstance(value, cls):
        return value
    if is_dataclass(value) and not isinstance(value, type):
        value = {f.name: getattr(value, f.name) for f in fields(value)}
    known = {f.name for f in fields(cls)}
    return cls(**{k: v for k, v in value.items() if k in known})


class JobClass(StrEnum):
    SHORT = "short"
    LONG = "long"


class EventType(StrEnum):
    APPROVAL = "approval"  # draft approval or rejection
    CANCEL = "cancel"  # cancellation request
    TEST_EVENT = "test_event"  # generic external event (ignored / logged)


@dataclass
class JobSpec:
    job_id: str
    tenant_id: str
    request: str = ""
    priority: int = 0
    job_class: str = JobClass.SHORT.value
    deadline_iso: Optional[str] = None  # ISO-8601 UTC; None => default deadline
    max_loop_iterations: int = 3
    # Keep the relative value because deadline_iso changes between retries.
    deadline_seconds: int = 0
    created_iso: str = ""
    requested_deadline_iso: str | None = None


@dataclass
class ExternalEvent:
    event_id: str
    job_id: str
    event_type: str = EventType.TEST_EVENT.value
    payload: dict = field(default_factory=dict)
    received_iso: str = ""
    # Submission-time approval eligibility, persisted for outbox redelivery.
    awaiting_approval: bool | None = None


@dataclass
class ApprovalRequest:
    approval_id: str
    job_id: str
    draft_summary: str
    created_iso: str


@dataclass
class JobStatus:
    job_id: str
    tenant_id: str
    state: str
    job_class: str = JobClass.SHORT.value
    priority: int = 0
    error: str = ""
    created_iso: str = ""
    started_iso: str = ""
    completed_iso: str = ""
    deadline_iso: str = ""
    phase: str = ""
    report_path: str = ""
    publication: str = ""
    pending_approval_id: str = ""
    awaiting_approval: bool = False  # state == WAITING_EVENT and no decision fixed
    approvals: list = field(default_factory=list)
    dup_events: int = 0
    late_events: int = 0
    cancel_requested: bool = False
    published: bool = False  # point of no return: the side effect has committed
    terminal_transitions: int = (
        0  # 1 = the single legitimate terminal transition; >1 = a mutation
    )
    steps_executed: int = 0
    run_id: str = ""
    related_work_verdict: str = ""
    related_work_reason: str = ""
    papers_reviewed: int = 0
    review_search_round: int = 0
    related_work_papers: list = field(default_factory=list)
    literature_notes: list = field(default_factory=list)
    search_budget_exhausted: bool = False


@dataclass
class LoadSnapshot:
    policy: str
    queued_total: int
    running_total: int
    running_per_user: dict
    queue_per_user: dict
    admitted_total: int
    rejected_total: int
    completed_total: int
    oldest_queued_age_seconds: float = 0.0
    max_concurrency: int = 0
    max_per_user: int = 0
    queue_limit: int = 0
    rollover_count: int = 0
    # WAITING_EVENT jobs have released their execution slot.
    waiting_total: int = 0
    active_total: int = 0


@dataclass
class WorkflowConfig:
    """Runtime settings captured as durable workflow input."""

    max_steps: int = 40
    default_deadline_seconds: int = 600
    delay_short_max: float = 0.4
    delay_long_max: float = 3.0
    # A positive value replaces the normal delay for publication only.
    publish_delay_max: float = 0.0
    # Durable idle used by the restart-between-steps experiment.
    step_boundary_delay_seconds: float = 0.0
    # Cap retained event IDs/results; cancellation itself remains durable.
    max_events_per_job: int = 1000
    review_search_max_rounds: int = 2
    review_search_max_queries: int = 3
    max_attempts: int = 3
    initial_interval: float = 1.0
    backoff: float = 2.0
    maximum_interval: float = 10.0
    start_to_close_timeout: float = 60.0
    non_retryable_error_types: list = field(default_factory=lambda: ["PermanentError"])

    @classmethod
    def from_settings(cls):
        from . import config

        s = config.SETTINGS
        return cls(
            max_steps=s.limits.max_steps,
            default_deadline_seconds=s.limits.default_deadline_seconds,
            delay_short_max=s.agent.delay_short_max,
            delay_long_max=s.agent.delay_long_max,
            publish_delay_max=s.agent.publish_delay_max,
            step_boundary_delay_seconds=s.agent.step_boundary_delay_seconds,
            max_events_per_job=s.agent.max_events_per_job,
            review_search_max_rounds=s.agent.review_search_max_rounds,
            review_search_max_queries=s.agent.review_search_max_queries,
            max_attempts=s.retry.max_attempts,
            initial_interval=s.retry.initial_interval,
            backoff=s.retry.backoff,
            maximum_interval=s.retry.maximum_interval,
            start_to_close_timeout=s.retry.start_to_close_timeout,
            non_retryable_error_types=list(s.retry.non_retryable_error_types),
        )


@dataclass
class JobSnapshot:
    """Durable state carried across a job workflow's continue_as_new."""

    spec: dict  # JobSpec asdict
    literature: dict = field(default_factory=dict)
    cfg: Optional[dict] = None
    phase: int = 0  # which step _main resumes at (see _PHASE_*)
    papers: list = field(default_factory=list)
    rw: Optional[dict] = None
    report: str = ""
    report_path: str = ""
    publication: str = ""
    state: str = ""
    error: str = ""
    deadline_iso: str = ""
    approval_decision: Optional[str] = None
    cancel_requested: bool = False
    pending_approval: Optional[dict] = None
    approvals: list = field(default_factory=list)
    seen_events: list = field(default_factory=list)  # ordered event_ids (bounded)
    event_results: dict = field(default_factory=dict)
    dup_events: int = 0
    late_events: int = 0
    published: bool = False
    terminal_transitions: int = 0
    steps_executed: int = 0
    review_search_round: int = 0


@dataclass
class Paper:
    id: str
    title: str
    authors: str
    claim: str  # abstract for Arxiv results; synthetic claim for the simulator
    source_url: str = ""
    paper_text: str = ""
    text_source: str = ""
    retrieval_warning: str = ""


@dataclass
class RelatedWorkResult:
    papers: list
    verdict: str  # "ready" | "limited"
    reason: str
