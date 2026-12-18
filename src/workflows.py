import asyncio
import dataclasses
from bisect import bisect_right
from datetime import datetime, timedelta, timezone

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError
from temporalio.workflow import ParentClosePolicy

from . import models

# Non-determinism-safe modules (I/O, network, random) are only imported at
# activity boundaries; mark them pass-through so workflow validation's sandbox
# does not reject their import-time side effects.
with workflow.unsafe.imports_passed_through():
    from .activities import (
        literature_step,
        publish_step,
        record_status,
        save_report_step,
        search_step,
    )


class _DeadlineExceeded(Exception):
    pass


class _Cancelled(Exception):
    pass


class _StepsExceeded(Exception):
    pass


def _now() -> datetime:
    return workflow.now()


async def _run_activity(fn, *args, **kwargs):
    return await workflow.execute_activity(fn, args=list(args), **kwargs)


@workflow.defn
class ResearchJobWorkflow:
    def __init__(self) -> None:
        self.spec: models.JobSpec | None = None
        # Durable settings for this workflow run.
        self.cfg: models.WorkflowConfig | None = None
        self.state: str = models.JobState.QUEUED.value
        self.error: str = ""
        self.report: str = ""
        self.report_path: str = ""
        self.publication: str = ""
        self.pending_approval: models.ApprovalRequest | None = None
        self.approval_received: bool = False
        self.approval_decision: str | None = None  # once set (approve|reject), fixed
        self.cancel_requested: bool = False
        self.resume_granted: bool = False
        # insertion-ordered event_id -> True (dedup), bounded
        self.seen_events: dict = {}
        self.dup_events: int = 0
        self.late_events: int = 0
        # Once publication commits, cancel/deadline cannot change the outcome.
        self.published: bool = False
        # count of terminal transitions (1 = legitimate)
        self.terminal_transitions: int = 0
        self.steps_executed: int = 0
        # event_id -> confirmed processing result
        self.event_results: dict = {}
        self._deadline: datetime | None = None
        self.approvals: list = []
        # Phase and completed results survive history compaction.
        self.phase: int = 0
        self.papers: list = []
        self.rw: models.RelatedWorkResult | None = None
        self.review_search_round: int = 0
        self._events_since_continue: int = 0
        self.literature: dict = {}

    # _main phase constants (also used by JobSnapshot.phase to resume).
    _PHASE_PLAN = 0
    _PHASE_SEARCH = 1
    _PHASE_REVIEW = 2
    _PHASE_OUTLINE = 3
    _PHASE_SUMMARIZE = 4
    _PHASE_APPROVAL = 5
    _PHASE_SAVE = 6
    _PHASE_PUBLISH = 7

    @workflow.signal
    async def submit_event(self, event: models.ExternalEvent) -> None:
        # Every signal grows the Temporal history regardless of dedup, so count it
        # toward the bounded-history continue_as_new trigger.
        self._events_since_continue += 1
        if event.event_id in self.seen_events:
            # Keep the original outcome queryable if the first ACK was lost.
            self.dup_events += 1
            return
        self.seen_events[event.event_id] = True
        if self.state in models.TERMINAL_STATES:
            self.event_results[event.event_id] = {
                "event_id": event.event_id,
                "event_type": event.event_type,
                "outcome": "ignored_terminal",
                "state_before": self.state,
                "state_after": self.state,
            }
            self._bound_event_state()
            return
        sb = self.state
        if event.event_type == models.EventType.CANCEL.value:
            self.cancel_requested = True
            self.event_results[event.event_id] = {
                "event_id": event.event_id,
                "event_type": event.event_type,
                "outcome": "cancel_requested",
                "state_before": sb,
                "state_after": self.state,
            }
        elif event.event_type == models.EventType.APPROVAL.value:
            aid = event.payload.get("approval_id")
            decision = event.payload.get("decision")
            if self.approval_decision is not None:
                # The first valid decision is final.
                self.late_events += 1
                self.event_results[event.event_id] = {
                    "event_id": event.event_id,
                    "event_type": event.event_type,
                    "outcome": "ignored_decision_fixed",
                    "approval_id": aid,
                    "decision": decision,
                    "state_before": sb,
                    "state_after": self.state,
                }
            elif self.pending_approval and aid == self.pending_approval.approval_id:
                if event.awaiting_approval is False:
                    # A premature approval remains invalid after delayed delivery.
                    self.late_events += 1
                    self.event_results[event.event_id] = {
                        "event_id": event.event_id,
                        "event_type": event.event_type,
                        "outcome": "late_approval",
                        "approval_id": aid,
                        "decision": decision,
                        "state_before": sb,
                        "state_after": self.state,
                    }
                else:
                    self.approval_received = True
                    self.approval_decision = decision
                    self.approvals.append({"approval_id": aid, "decision": decision})
                    self.event_results[event.event_id] = {
                        "event_id": event.event_id,
                        "event_type": event.event_type,
                        "outcome": "approved" if decision == "approve" else "rejected",
                        "approval_id": aid,
                        "decision": decision,
                        "state_before": sb,
                        "state_after": self.state,
                    }
            else:
                # approval in an inappropriate state / unknown approval_id
                self.late_events += 1
                self.event_results[event.event_id] = {
                    "event_id": event.event_id,
                    "event_type": event.event_type,
                    "outcome": "late_approval",
                    "approval_id": aid,
                    "decision": decision,
                    "state_before": sb,
                    "state_after": self.state,
                }
        else:  # test_event and any unknown-but-validated event
            self.event_results[event.event_id] = {
                "event_id": event.event_id,
                "event_type": event.event_type,
                "outcome": "logged",
                "state_before": sb,
                "state_after": self.state,
            }
        self._bound_event_state()

    @workflow.signal
    async def slot_granted(self, job_id: str) -> None:
        self.resume_granted = True

    @workflow.query
    def get_report(self) -> str:
        """Expose the actual draft for review before any publication occurs."""
        return self.report

    @workflow.query
    def get_status(self) -> models.JobStatus:
        return models.JobStatus(
            job_id=self.spec.job_id if self.spec else "",
            tenant_id=self.spec.tenant_id if self.spec else "",
            state=self.state,
            phase=(
                "plan_search",
                "search",
                "review_papers",
                "outline_summary",
                "summarize_papers",
                "approval",
                "save_report",
                "publish",
            )[self.phase],
            job_class=self.spec.job_class if self.spec else models.JobClass.SHORT.value,
            priority=self.spec.priority if self.spec else 0,
            error=self.error,
            created_iso=self.spec.created_iso if self.spec else "",
            deadline_iso=self._deadline.isoformat() if self._deadline else "",
            report_path=self.report_path,
            publication=self.publication,
            pending_approval_id=self.pending_approval.approval_id
            if self.pending_approval
            else "",
            awaiting_approval=bool(
                self.pending_approval
                and self.approval_decision is None
                and not self.cancel_requested
                and self.state == models.JobState.WAITING_EVENT.value
            ),
            approvals=list(self.approvals),
            dup_events=self.dup_events,
            late_events=self.late_events,
            cancel_requested=self.cancel_requested,
            published=self.published,
            terminal_transitions=self.terminal_transitions,
            steps_executed=self.steps_executed,
            run_id=workflow.info().run_id,
            related_work_verdict=self.rw.verdict if self.rw else "",
            related_work_reason=self.rw.reason if self.rw else "",
            papers_reviewed=len(self.papers),
            review_search_round=self.review_search_round,
            related_work_papers=[
                {
                    "id": p.id,
                    "title": p.title,
                    "authors": p.authors,
                    "text_source": p.text_source,
                    "retrieval_warning": p.retrieval_warning,
                    "source_url": p.source_url,
                }
                for p in self.papers
            ],
            literature_notes=list(self.literature.get("notes", [])),
            search_budget_exhausted=bool(
                self.literature.get("search_budget_exhausted", False)
            ),
        )

    @workflow.query
    def get_event_result(self, event_id: str) -> dict | None:
        return self.event_results.get(event_id)

    def _remaining(self) -> timedelta:
        return self._deadline - _now()

    def _check_deadline(self) -> None:
        if self._remaining() <= timedelta(0):
            raise _DeadlineExceeded()

    def _check_boundary(self) -> None:
        # Race rule at each step boundary: cancellation beats deadline.
        if self.cancel_requested:
            raise _Cancelled()
        self._check_deadline()

    def _cfg(self) -> models.WorkflowConfig:
        # Workflow code must never read environment/config: it is non-deterministic
        # and the sandbox forbids importing it. The scheduler passes the durable
        # config as input; the dataclass defaults are the workflow-safe fallback
        # (reached by a signal that arrives before run()).
        return self.cfg or models.WorkflowConfig()

    def _count_step(self) -> None:
        # Count logical agent steps and enforce the global MAX_STEPS cap (from the
        # creation-time snapshot, so a restart with a different MAX_STEPS does not
        # change in-flight jobs); the follow-up search limit must not bypass it.
        if self.steps_executed >= self._cfg().max_steps:
            raise _StepsExceeded()
        self.steps_executed += 1

    def _bound_event_state(self) -> None:
        # Retain only the most recent event IDs/results. Cancellation has separate
        # durable state and is not affected by this cap.
        cap = self._cfg().max_events_per_job
        if len(self.seen_events) <= cap:
            return
        drop = list(self.seen_events.keys())[: len(self.seen_events) - cap]
        for eid in drop:
            self.seen_events.pop(eid, None)
            self.event_results.pop(eid, None)

    def _retry_policy(self) -> RetryPolicy:
        c = self._cfg()
        return RetryPolicy(
            maximum_attempts=c.max_attempts,
            initial_interval=timedelta(seconds=c.initial_interval),
            backoff_coefficient=c.backoff,
            maximum_interval=timedelta(seconds=c.maximum_interval),
            non_retryable_error_types=list(c.non_retryable_error_types),
        )

    def _delay(self, job_class: str) -> float:
        c = self._cfg()
        if job_class == models.JobClass.LONG.value:
            return c.delay_long_max
        return c.delay_short_max

    def _publish_delay(self, delay: float) -> float:
        # Allow the point-of-no-return side-effect activity to be made deliberately
        # long (publish_delay_max) while the pre-approval research steps stay fast.
        # 0 => fall back to the job-class delay.
        pub = self._cfg().publish_delay_max
        return pub if pub > 0 else delay

    async def _exec(self, fn, *args):
        c = self._cfg()
        return await _run_activity(
            fn,
            *args,
            start_to_close_timeout=timedelta(seconds=c.start_to_close_timeout),
            heartbeat_timeout=timedelta(seconds=c.start_to_close_timeout),
            retry_policy=self._retry_policy(),
        )

    async def _notify_parent(self, signal_name: str, payload) -> None:
        parent = workflow.info().parent
        if parent is None:
            return
        try:
            await workflow.get_external_workflow_handle(parent.workflow_id).signal(
                signal_name, payload
            )
        except Exception:  # parent gone; best-effort
            pass

    async def _step_boundary_pause(self) -> None:
        # Hold a durable workflow boundary for the restart experiment. The pause is
        # applied after plan_search, where the experiment kills the worker.
        delay = self._cfg().step_boundary_delay_seconds
        if delay > 0:
            await asyncio.sleep(delay)

    @workflow.run
    async def run(self, spec, cfg: models.WorkflowConfig | None = None) -> str:
        # Resolve settings before computing the deadline or starting an activity.
        snap = spec if (isinstance(spec, dict) and spec.get("__job_snapshot")) else None
        if snap and snap.get("cfg"):
            self.cfg = models.as_obj(snap["cfg"], models.WorkflowConfig)
        elif cfg is not None:
            self.cfg = models.as_obj(cfg, models.WorkflowConfig)
        else:
            # Direct start without input: use deterministic dataclass defaults, never
            # the process environment (workflow code must stay sandbox-safe).
            self.cfg = models.WorkflowConfig()
        if snap:
            # Restore the phase and completed results after continue_as_new.
            self._restore_snapshot(spec)
        else:
            self.spec = models.as_obj(spec, models.JobSpec)
            try:
                if self.spec.deadline_iso:
                    self._deadline = datetime.fromisoformat(
                        self.spec.deadline_iso
                    ).astimezone(timezone.utc)
                else:
                    self._deadline = _now() + timedelta(
                        seconds=self._cfg().default_deadline_seconds
                    )
            except ValueError:
                # Use the recorded default for malformed legacy deadlines.
                self._deadline = _now() + timedelta(
                    seconds=self._cfg().default_deadline_seconds
                )
            self.state = models.JobState.RUNNING.value
        delay = self._delay(self.spec.job_class)
        try:
            if not snap:
                await self._exec(
                    record_status,
                    self.spec.job_id,
                    models.JobState.RUNNING.value,
                    "",
                    _now().isoformat(),
                    "",
                    workflow.info().run_id,
                )
            outcome = await self._main(delay)
        except _Cancelled:
            outcome, self.error = models.JobState.CANCELLED.value, "cancelled"
        except _DeadlineExceeded:
            outcome, self.error = models.JobState.TIMED_OUT.value, "deadline exceeded"
        except _StepsExceeded:
            outcome, self.error = (
                models.JobState.FAILED.value,
                f"max steps exceeded ({self._cfg().max_steps})",
            )
        except ActivityError as e:
            cause = getattr(e, "cause", None)
            ctype = getattr(cause, "type", None)
            cmsg = getattr(cause, "message", None) or str(e)
            if ctype == "PermanentError":
                outcome, self.error = (
                    models.JobState.FAILED.value,
                    f"permanent error: {cmsg}",
                )
            else:
                outcome, self.error = (
                    models.JobState.FAILED.value,
                    f"transient errors exhausted after retries: {cmsg}",
                )
        except Exception as e:
            outcome, self.error = (
                models.JobState.FAILED.value,
                f"transient errors exhausted: {e}",
            )

        self.state = outcome
        # Count actual terminal transitions: exactly one is legitimate; a value > 1
        # would mean the terminal state was mutated (which the race rule forbids).
        self.terminal_transitions += 1
        try:
            await self._exec(
                record_status,
                self.spec.job_id,
                outcome,
                self.error,
                "",
                _now().isoformat(),
                workflow.info().run_id,
                dataclasses.asdict(self.get_status()),
            )
        finally:
            # Even an exhausted projection retry must release scheduler capacity.
            await self._notify_parent("job_done", self.spec.job_id)
        return outcome

    async def _main(self, delay: float) -> str:
        if self.phase < self._PHASE_APPROVAL:
            await self._literature_main(delay)
        while True:
            if self.phase == self._PHASE_APPROVAL:
                self._maybe_continue()
                self._check_boundary()
                approval = await self._await_approval()
                if approval == models.JobState.CANCELLED.value:
                    return models.JobState.CANCELLED.value
                if approval == models.JobState.FAILED.value:  # rejected
                    self.error = "draft rejected by approver"
                    return models.JobState.FAILED.value
                self.phase = self._PHASE_SAVE
            elif self.phase == self._PHASE_SAVE:
                self._maybe_continue()
                self._check_boundary()
                self._count_step()
                self.report_path = await self._exec(
                    save_report_step, self.spec.job_id, self.spec.tenant_id, self.report
                )
                self.phase = self._PHASE_PUBLISH
            elif self.phase == self._PHASE_PUBLISH:
                self._maybe_continue()
                self._check_boundary()
                self._count_step()
                pub = await self._exec(
                    publish_step,
                    self.spec.job_id,
                    self.spec.tenant_id,
                    self.report,
                    self._publish_delay(delay),
                )
                self.publication = pub.get("publication_id", "")
                # Publication is the point of no return; the outcome is now success.
                self.published = True
                return models.JobState.SUCCEEDED.value
            else:
                raise _StepsExceeded()  # defensive: unknown phase is a bounded failure

    def _maybe_continue(self) -> None:
        # Compact event-heavy histories at a step boundary.
        if self._events_since_continue >= self._cfg().max_events_per_job:
            # Temporal returns continue_as_new input as a dict.
            workflow.continue_as_new(
                {**dataclasses.asdict(self._snapshot_obj()), "__job_snapshot": True}
            )

    async def _literature_main(self, delay: float) -> None:
        # Results and phase are durable, including follow-up search decisions.
        while self.phase < self._PHASE_APPROVAL:
            self._maybe_continue()
            self._check_boundary()
            self._count_step()
            if self.phase == self._PHASE_PLAN:
                self.literature = await self._exec(
                    literature_step, self.spec, "plan_search", {}, delay
                )
                await self._step_boundary_pause()
                self.phase = self._PHASE_SEARCH
            elif self.phase == self._PHASE_SEARCH:
                found = await self._exec(
                    search_step,
                    self.spec,
                    self.literature["request"],
                    self.literature["queries"],
                    delay,
                )
                merged = {p.id: p for p in self.papers}
                for p in found:
                    paper = models.as_obj(p, models.Paper)
                    merged.setdefault(paper.id, paper)
                self.papers = list(merged.values())
                self.phase = self._PHASE_REVIEW
            elif self.phase == self._PHASE_REVIEW:
                review = await self._exec(
                    literature_step,
                    self.spec,
                    "review_papers",
                    {
                        **self.literature,
                        "papers": [dataclasses.asdict(p) for p in self.papers],
                    },
                    delay,
                )
                self.literature.update(review)
                cap = min(
                    self._cfg().review_search_max_rounds,
                    self.spec.max_loop_iterations - 1,
                )
                if review["action"] == "search_more" and self.review_search_round < cap:
                    self.review_search_round += 1
                    self.literature["queries"] = review["queries"][
                        : self._cfg().review_search_max_queries
                    ]
                    self.phase = self._PHASE_SEARCH
                else:
                    limited = review["action"] == "search_more"
                    self.literature["search_budget_exhausted"] = limited
                    self.rw = models.RelatedWorkResult(
                        self.papers, "limited" if limited else "ready", review["reason"]
                    )
                    self.phase = self._PHASE_OUTLINE
            elif self.phase == self._PHASE_OUTLINE:
                self.literature["outline"] = await self._exec(
                    literature_step,
                    self.spec,
                    "outline_summary",
                    self.literature,
                    delay,
                )
                self.phase = self._PHASE_SUMMARIZE
            elif self.phase == self._PHASE_SUMMARIZE:
                self.report = await self._exec(
                    literature_step,
                    self.spec,
                    "summarize_papers",
                    {
                        **self.literature,
                        "papers": [dataclasses.asdict(p) for p in self.papers],
                    },
                    delay,
                )
                self.phase = self._PHASE_APPROVAL

    def _snapshot_obj(self) -> models.JobSnapshot:
        return models.JobSnapshot(
            spec=dataclasses.asdict(self.spec),
            literature=dict(getattr(self, "literature", {})),
            cfg=dataclasses.asdict(self.cfg) if self.cfg else None,
            phase=self.phase,
            papers=[dataclasses.asdict(p) for p in self.papers],
            rw=dataclasses.asdict(self.rw) if self.rw else None,
            review_search_round=getattr(self, "review_search_round", 0),
            report=self.report,
            report_path=self.report_path,
            publication=self.publication,
            state=self.state,
            error=self.error,
            deadline_iso=self._deadline.isoformat() if self._deadline else "",
            approval_decision=self.approval_decision,
            cancel_requested=self.cancel_requested,
            pending_approval=dataclasses.asdict(self.pending_approval)
            if self.pending_approval
            else None,
            approvals=list(self.approvals),
            seen_events=list(self.seen_events.keys()),
            event_results=dict(self.event_results),
            dup_events=self.dup_events,
            late_events=self.late_events,
            published=self.published,
            terminal_transitions=self.terminal_transitions,
            steps_executed=self.steps_executed,
        )

    def _restore_snapshot(self, snap) -> None:
        # `snap` is the continue_as_new input: a marked dict (Temporal hands dicts
        # back) or a JobSnapshot (unit tests). Normalize to a JobSnapshot.
        if not isinstance(snap, models.JobSnapshot):
            snap = models.as_obj(snap, models.JobSnapshot)
        self.spec = models.as_obj(snap.spec, models.JobSpec)
        self.literature = dict(snap.literature)
        self.phase = snap.phase
        self.papers = [models.as_obj(p, models.Paper) for p in snap.papers]
        self.rw = models.as_obj(snap.rw, models.RelatedWorkResult)
        self.review_search_round = snap.review_search_round
        self.report = snap.report
        self.report_path = snap.report_path
        self.publication = snap.publication
        self.state = snap.state
        self.error = snap.error
        self._deadline = (
            datetime.fromisoformat(snap.deadline_iso) if snap.deadline_iso else None
        )
        self.approval_decision = snap.approval_decision
        self.approval_received = snap.approval_decision is not None
        self.cancel_requested = snap.cancel_requested
        self.pending_approval = models.as_obj(
            snap.pending_approval, models.ApprovalRequest
        )
        self.approvals = list(snap.approvals)
        self.seen_events = {eid: True for eid in snap.seen_events}
        self.event_results = dict(snap.event_results)
        self.dup_events = snap.dup_events
        self.late_events = snap.late_events
        self.published = snap.published
        self.terminal_transitions = snap.terminal_transitions
        self.steps_executed = snap.steps_executed
        # A rollover compacts history, so the pressure counter restarts at zero.
        self._events_since_continue = 0

    def _ensure_pending_approval(self) -> models.ApprovalRequest:
        # Created once per job: the approval_id is the correlation key and must not
        # change when the workflow resumes after continue_as_new.
        if self.pending_approval is None:
            self.pending_approval = models.ApprovalRequest(
                approval_id=f"{self.spec.job_id}:approval:1",
                job_id=self.spec.job_id,
                draft_summary=self.report[:200],
                created_iso=_now().isoformat(),
            )
        return self.pending_approval

    async def _await_approval(self) -> str:
        # A resumed run may already carry a decision (or a cancellation): never go
        # back to WAITING_EVENT in that case, and never regenerate the approval id.
        if self.approval_decision is None and not self.cancel_requested:
            self.state = models.JobState.WAITING_EVENT.value
            self._ensure_pending_approval()
            await self._exec(
                record_status,
                self.spec.job_id,
                models.JobState.WAITING_EVENT.value,
                "",
                "",
                "",
                workflow.info().run_id,
                dataclasses.asdict(self.get_status()),
                self.report,
            )
            # Release the scheduler slot while waiting (waiting != executing).
            await self._notify_parent("job_waiting", self.spec.job_id)

            remaining = self._remaining().total_seconds()
            if remaining <= 0:
                raise _DeadlineExceeded()
            try:
                await workflow.wait_condition(
                    lambda: self.approval_received
                    or self.cancel_requested
                    or self._events_since_continue >= self._cfg().max_events_per_job,
                    timeout=remaining,
                    timeout_summary="wait-for-approval",
                )
            except asyncio.TimeoutError:
                raise _DeadlineExceeded() from None
            # Compact history if too many events arrive during the approval wait.
            self._maybe_continue()

        self._check_boundary()
        if self.approval_decision != "approve":
            return models.JobState.FAILED.value

        # Approved: re-acquire a scheduler slot to finish (bounded tail).
        self.state = models.JobState.RUNNING.value
        await self._exec(
            record_status, self.spec.job_id, models.JobState.RUNNING.value, "", "", ""
        )
        await self._notify_parent("job_resumed", self.spec.job_id)
        remaining = self._remaining().total_seconds()
        if remaining <= 0:
            raise _DeadlineExceeded()
        if (
            workflow.info().parent is not None
        ):  # only wait for a slot under the scheduler
            try:
                await workflow.wait_condition(
                    lambda: self.resume_granted or self.cancel_requested,
                    timeout=remaining,
                    timeout_summary="wait-for-slot",
                )
            except asyncio.TimeoutError:
                raise _DeadlineExceeded() from None
            if self.cancel_requested:
                return models.JobState.CANCELLED.value
        return models.JobState.RUNNING.value


@workflow.defn
class SchedulerWorkflow:
    # Bound workflow-history growth by rolling over (continue_as_new) once this
    # many jobs have completed since the last rollover.
    ROLLOVER_AFTER = 40

    def __init__(self) -> None:
        # These values are restored from durable input, not mutable environment.
        self.policy_name = "fifo"
        self.max_concurrency = 0
        self.max_per_user = 0
        self.queue_limit = 0
        self.wcfg: models.WorkflowConfig = (
            models.WorkflowConfig()
        )  # durable per-job config
        self.task_queue: str = ""
        self.pending: dict[str, list[str]] = {}  # user -> ordered job_ids
        self.job_specs: dict[str, models.JobSpec] = {}
        self.job_user: dict[str, str] = {}
        self.job_mode: dict[str, str] = {}  # running | waiting | done
        # resume_pending: job_id -> time it requested a slot. A dict (insertion-ordered)
        # is deterministic across replay (signals arrive in history order).
        self.resume_pending: dict[str, datetime] = {}
        self.running: set[str] = set()
        self.running_per_user: dict[str, int] = {}
        self.last_user: str | None = None
        self.pending_ids: set = (
            set()
        )  # O(1) membership only; never iterated for ordering
        # Multiple signals can share a workflow timestamp. Preserve their order.
        self.arrival_order: dict[str, int] | None = {}
        self.admitted_total: int = 0
        self.rejected_total: int = 0
        self.completed_total: int = 0
        self.enqueued_at: dict[str, datetime] = {}
        self.deadline_by_job: dict[str, datetime] = {}
        # Signals arriving before restoration are buffered in _deferred.
        self._ready: bool = False
        # (name, args) pairs for stateful signals received before run() initialized
        # state. Drained (replayed in order) once run() is ready, so no signal that
        # raced a workflow-start / continue_as_new boundary is ever lost.
        self._deferred: list = []
        # Durable cancellation: job_id -> source. Set by cancel_queued regardless of
        # state, so a cancel arriving in the QUEUED->RUNNING dispatch window is not
        # lost: _start_child / _dispatch check it before launching the child.
        self.cancel_requested: dict[str, str] = {}
        # Durable admission result: "admitted" or "rejected".
        self.admission: dict[str, str] = {}
        # Prevent an evicted rejected ID from being admitted by a later retry.
        self.rejected_ids: dict[str, bool] = {}
        # continue_as_new bookkeeping
        self._since_rollover: int = 0
        self.rollover_count: int = 0

    def _defer_if_not_ready(self, name: str, *args) -> bool:
        # Buffer a stateful signal if the scheduler has not initialized its state
        # yet (a signal that raced workflow start / continue_as_new). Returns True
        # if the signal was deferred and the caller should return now.
        if not self._ready:
            self._deferred.append((name, args))
            return True
        return False

    async def _drain_deferred(self) -> None:
        # Replay any signals that arrived before run() initialized state, in arrival
        # order. Handlers re-check their idempotency/state guards, so replay is safe.
        while self._deferred:
            name, args = self._deferred.pop(0)
            await getattr(self, name)(*args)

    @workflow.signal
    async def submit(self, spec: models.JobSpec) -> None:
        if self._defer_if_not_ready("submit", spec):
            return
        spec = models.as_obj(spec, models.JobSpec)
        if spec.job_id in self.job_specs:
            self.admission[spec.job_id] = self.admission.get(spec.job_id, "admitted")
            return  # duplicate submit (idempotent)
        # A rejected job never enters the dispatch structures.
        if spec.job_id in self.rejected_ids:
            self.admission[spec.job_id] = "rejected"
            await self._run_scheduler_activity(
                record_status,
                spec.job_id,
                models.REJECTED_STATE,
                "rejected at admission",
                "",
                "",
            )
            return
        # The API waits for this durable admission decision before responding.
        if self.queue_limit and self._active_total() >= self.queue_limit:
            self.rejected_total += 1
            self._since_rollover += 1
            self.rejected_ids[spec.job_id] = True
            self.admission[spec.job_id] = "rejected"
            self._bound_admission()
            await self._run_scheduler_activity(
                record_status,
                spec.job_id,
                models.REJECTED_STATE,
                "queue limit exceeded",
                "",
                "",
            )
            return
        self.job_specs[spec.job_id] = spec
        self.job_user[spec.job_id] = spec.tenant_id
        self.pending.setdefault(spec.tenant_id, []).append(spec.job_id)
        self.pending_ids.add(spec.job_id)
        self.enqueued_at[spec.job_id] = _now()
        self.deadline_by_job[spec.job_id] = self._deadline_of(spec)
        self.admitted_total += 1
        if self.arrival_order is not None:
            self.arrival_order[spec.job_id] = self.admitted_total
        self.admission[spec.job_id] = "admitted"
        self._bound_admission()
        # Honor a cancel that arrived before the submit signal.
        if spec.job_id in self.cancel_requested:
            user = self.job_user[spec.job_id]
            self.pending[user].remove(spec.job_id)
            if not self.pending[user]:
                self.pending.pop(user, None)
            self.pending_ids.discard(spec.job_id)
            self.job_mode[spec.job_id] = "done"
            self.completed_total += 1
            self._since_rollover += 1
            await self._run_scheduler_activity(
                record_status,
                spec.job_id,
                models.JobState.CANCELLED.value,
                "cancelled before dispatch (race)",
                "",
                _now().isoformat(),
            )
            self._forget(spec.job_id)

    @workflow.query
    def get_admission(self, job_id: str) -> str:
        return self.admission.get(job_id, "pending")

    def _rt(self) -> timedelta:
        # Durable start_to_close_timeout from the creation-time WorkflowConfig.
        return timedelta(seconds=self.wcfg.start_to_close_timeout)

    def _retry_policy(self) -> RetryPolicy:
        c = self.wcfg
        return RetryPolicy(
            maximum_attempts=c.max_attempts,
            initial_interval=timedelta(seconds=c.initial_interval),
            backoff_coefficient=c.backoff,
            maximum_interval=timedelta(seconds=c.maximum_interval),
            non_retryable_error_types=list(c.non_retryable_error_types),
        )

    async def _run_scheduler_activity(self, fn, *args) -> None:
        # Run a scheduler-side activity (record_status) with durable, replay-safe
        # retry/timeout taken from the creation-time WorkflowConfig (never env).
        await _run_activity(
            fn,
            *args,
            start_to_close_timeout=self._rt(),
            heartbeat_timeout=self._rt(),
            retry_policy=self._retry_policy(),
        )

    def _deadline_of(self, spec: models.JobSpec) -> datetime:
        if spec.deadline_iso:
            try:
                return datetime.fromisoformat(spec.deadline_iso).astimezone(
                    timezone.utc
                )
            except ValueError:
                pass
        return _now() + timedelta(seconds=self.wcfg.default_deadline_seconds)

    def _next_queued_deadline(self) -> datetime | None:
        # min() is order-independent over the set, so this is replay-deterministic.
        dl = [
            self.deadline_by_job[jid]
            for jid in self.pending_ids
            if jid in self.deadline_by_job
        ]
        return min(dl) if dl else None

    async def _expire_queued(self) -> None:
        now = _now()
        expired = [
            jid for jid in self.pending_ids if self.deadline_by_job.get(jid, now) <= now
        ]
        # Break equal enqueue times by job ID to keep replay deterministic.
        expired.sort(key=lambda jid: (self.enqueued_at.get(jid, now), jid))
        for jid in expired:
            user = self.job_user.get(jid)
            if user and jid in self.pending_ids:
                self.pending[user].remove(jid)
                if not self.pending[user]:
                    self.pending.pop(user, None)
                self.pending_ids.discard(jid)
                self.job_mode[jid] = "done"
                self.completed_total += 1
                self._since_rollover += 1
                await self._run_scheduler_activity(
                    record_status,
                    jid,
                    models.JobState.TIMED_OUT.value,
                    "deadline exceeded in queue",
                    "",
                    _now().isoformat(),
                )
                self._forget(jid)

    def _bound_admission(self) -> None:
        # Admission polling needs only a bounded window of terminal rejections.
        cap = self.queue_limit + self.max_concurrency + 1000
        if len(self.admission) > cap:
            for jid in list(self.admission):
                if len(self.admission) <= cap:
                    break
                if self.admission[jid] == "rejected":
                    self.admission.pop(jid, None)
                    self.rejected_ids.pop(jid, None)
        if len(self.rejected_ids) > cap:
            for jid in list(self.rejected_ids)[: len(self.rejected_ids) - cap]:
                self.rejected_ids.pop(jid, None)

    def _forget(self, job_id: str) -> None:
        """Drop a completed job from operational state, keeping aggregate counters."""
        if self.arrival_order is not None:
            self.arrival_order.pop(job_id, None)
        self.job_specs.pop(job_id, None)
        self.job_user.pop(job_id, None)
        self.job_mode.pop(job_id, None)
        self.enqueued_at.pop(job_id, None)
        self.deadline_by_job.pop(job_id, None)
        self.resume_pending.pop(job_id, None)
        self.cancel_requested.pop(job_id, None)
        self.admission.pop(job_id, None)
        self.rejected_ids.pop(job_id, None)
        self.pending_ids.discard(job_id)
        self.running.discard(job_id)
        for user, q in list(self.pending.items()):
            if job_id in q:
                q.remove(job_id)
                if not q:
                    self.pending.pop(user, None)

    @workflow.signal
    async def job_waiting(self, job_id: str) -> None:
        # Job entered WAITING_EVENT: release its slot (idempotent).
        if self._defer_if_not_ready("job_waiting", job_id):
            return
        if job_id in self.running:
            self._decrement(job_id)
            self.job_mode[job_id] = "waiting"
        # Re-deliver a recorded cancel now that the child is running.
        if job_id in self.cancel_requested:
            ev = models.ExternalEvent(
                event_id=f"sched-cancel-{job_id}-waiting",
                job_id=job_id,
                event_type=models.EventType.CANCEL.value,
                payload={},
                received_iso=_now().isoformat(),
            )
            try:
                await workflow.get_external_workflow_handle(job_id).signal(
                    "submit_event", ev
                )
            except Exception:
                pass

    @workflow.signal
    async def job_resumed(self, job_id: str) -> None:
        # Approved job wants a slot to finish. Unconditional so an early
        # arrival before job_waiting is processed cannot be lost (race-proof).
        if self._defer_if_not_ready("job_resumed", job_id):
            return
        if self.job_user.get(job_id) is None:
            spec = self.job_specs.get(job_id)
            if spec is not None:
                # Mapping was lost (e.g. a raced continue_as_new restore): recover it
                # so the resume is not orphaned and the child is granted a slot.
                self.job_user[job_id] = spec.tenant_id
            else:
                # Ready but the job is unknown (already forgotten/terminal): a late
                # resume for a finished job. Drop it — no slot to grant.
                return
        self.resume_pending.setdefault(job_id, _now())

    @workflow.signal
    async def job_done(self, job_id: str) -> None:
        if self._defer_if_not_ready("job_done", job_id):
            return
        if job_id not in self.job_specs:
            return  # duplicate or late completion signal: already accounted for
        if job_id in self.running:
            self._decrement(job_id)
        self.resume_pending.pop(job_id, None)
        self.job_mode[job_id] = "done"
        self.completed_total += 1
        self._since_rollover += 1
        self._forget(job_id)

    @workflow.signal
    async def cancel_queued(self, job_id: str) -> None:
        # Record intent before inspecting state to cover dispatch races.
        if self._defer_if_not_ready("cancel_queued", job_id):
            return
        self.cancel_requested[job_id] = "user"
        user = self.job_user.get(job_id)
        mode = self.job_mode.get(job_id)
        if job_id not in self.job_specs:
            # The submit signal has not been processed yet (create->cancel race).
            # Keep the durable flag: submit() will honor it by cancelling the job
            # as soon as it is admitted.
            return
        if mode == "done":
            # already-terminal: nothing to cancel
            self.cancel_requested.pop(job_id, None)
            return
        if mode is None:
            # still queued and never dispatched -> cancel here and now
            self.pending[user].remove(job_id)
            self.pending_ids.discard(job_id)
            if not self.pending[user]:
                self.pending.pop(user, None)
            self.job_mode[job_id] = "done"
            self.completed_total += 1
            self._since_rollover += 1
            await self._run_scheduler_activity(
                record_status,
                job_id,
                models.JobState.CANCELLED.value,
                "cancelled while queued",
                "",
                _now().isoformat(),
            )
            self._forget(job_id)
            return
        # dispatched (running/waiting): the child exists (or is about to). Signal it
        # directly so a cancel is not lost to the API's own signal racing the child
        # start. If the child does not exist yet, the durable cancel_requested flag
        # stops _start_child from launching it.
        if job_id in self.running or mode in ("running", "waiting"):
            ev = models.ExternalEvent(
                event_id=f"sched-cancel-{job_id}-{_now().timestamp()}",
                job_id=job_id,
                event_type=models.EventType.CANCEL.value,
                payload={},
                received_iso=_now().isoformat(),
            )
            try:
                await workflow.get_external_workflow_handle(job_id).signal(
                    "submit_event", ev
                )
            except Exception:
                pass  # child not yet created; durable flag will stop _start_child

    @workflow.query
    def get_load(self) -> models.LoadSnapshot:
        # oldest_queued_age must only reflect jobs still queued (not running/completed).
        queued_ages = [
            (_now() - self.enqueued_at[jid]).total_seconds()
            for jid in self.pending_ids
            if jid in self.enqueued_at
        ]
        per_user = {u: len(q) for u, q in self.pending.items()}
        for jid, since in self.resume_pending.items():
            if jid not in self.running:
                user = self.job_user[jid]
                per_user[user] = per_user.get(user, 0) + 1
                queued_ages.append((_now() - since).total_seconds())
        oldest = max(queued_ages, default=0.0)
        return models.LoadSnapshot(
            policy=self.policy_name,
            queued_total=sum(per_user.values()),
            running_total=len(self.running),
            running_per_user=dict(self.running_per_user),
            queue_per_user=per_user,
            admitted_total=self.admitted_total,
            rejected_total=self.rejected_total,
            completed_total=self.completed_total,
            oldest_queued_age_seconds=max(0.0, oldest),
            max_concurrency=self.max_concurrency,
            max_per_user=self.max_per_user,
            queue_limit=self.queue_limit,
            rollover_count=self.rollover_count,
            waiting_total=self._waiting_count(),
            active_total=self._active_total(),
        )

    def _pending_total(self) -> int:
        return sum(len(q) for q in self.pending.values())

    def _waiting_count(self) -> int:
        # Jobs in WAITING_EVENT that released their slot: non-terminal, not running,
        # not queued. They are counted by admission (active workload) but not queued.
        return sum(
            1
            for jid, mode in self.job_mode.items()
            if mode == "waiting" and jid not in self.resume_pending
        )

    def _active_total(self) -> int:
        # job_specs contains all queued, running and waiting jobs.
        return len(self.job_specs)

    def _decrement(self, job_id: str) -> None:
        if job_id in self.running:
            self.running.discard(job_id)
            u = self.job_user.get(job_id)
            if u:
                # Remove the user's counter entirely when it reaches zero so
                # running_per_user does not accumulate zero entries for tenants that
                # no longer have running jobs (bounded state).
                n = self.running_per_user.get(u, 0) - 1
                if n <= 0:
                    self.running_per_user.pop(u, None)
                else:
                    self.running_per_user[u] = n

    def _dispatchable(self) -> bool:
        # True iff _dispatch would grant/signal/start something. Held-slot resumes
        # need no new capacity; every other candidate is validated by the same
        # picker used for dispatch (single source of policy/capacity rules).
        if any(jid in self.running for jid in self.resume_pending):
            return True
        return self._pick_next() is not None

    async def _cancel_not_started(self, job_id: str) -> None:
        # Cancel a job that was picked for dispatch but has a durable cancel intent
        # (the QUEUED->RUNNING window): never launch it; record CANCELLED.
        if job_id in self.running:
            self._decrement(job_id)
        self.resume_pending.pop(job_id, None)
        self.cancel_requested.pop(job_id, None)
        self.admission.pop(job_id, None)
        self.job_mode[job_id] = "done"
        self.completed_total += 1
        self._since_rollover += 1
        await self._run_scheduler_activity(
            record_status,
            job_id,
            models.JobState.CANCELLED.value,
            "cancelled during dispatch",
            "",
            _now().isoformat(),
        )
        self._forget(job_id)

    async def _start_child(self, job_id: str) -> None:
        if job_id in self.cancel_requested:
            await self._cancel_not_started(job_id)
            return
        spec = self.job_specs[job_id]
        # Pass the durable per-job WorkflowConfig captured at scheduler creation
        # (never read mutable env inside the workflow). The child uses it as its
        # own creation-time config snapshot (restart-immune).
        await workflow.start_child_workflow(
            ResearchJobWorkflow,
            args=[spec, self.wcfg],
            id=job_id,
            task_queue=self.task_queue,
            # ABANDON: children are durable and report back via job_done/job_waiting,
            # so the scheduler's continue_as_new (which closes the old run) must NOT
            # terminate in-flight jobs (the default is TERMINATE).
            parent_close_policy=ParentClosePolicy.ABANDON,
        )

    @workflow.run
    async def run(self, state) -> None:
        self._restore(state)
        # Replay signals buffered while the state was being restored.
        self._ready = True
        await self._drain_deferred()
        await self._expire_queued()
        await self._dispatch()
        while True:
            deadline = self._next_queued_deadline()
            timeout = (
                max(0.0, (deadline - _now()).total_seconds()) if deadline else None
            )
            try:
                await workflow.wait_condition(
                    lambda: (
                        self._dispatchable()
                        # A full pool can receive its first or an earlier deadline.
                        # Re-arm the timer even when no slot became available.
                        or self._next_queued_deadline() != deadline
                        # Roll over after a batch even under sustained load.
                        or self._since_rollover >= self.ROLLOVER_AFTER
                    ),
                    timeout=timeout,
                    timeout_summary="scheduler-dispatch",
                )
            except asyncio.TimeoutError:
                pass  # timer fired: a queued job may have passed its deadline
            await self._expire_queued()
            await self._dispatch()
            # In-flight children survive continue_as_new via ABANDON.
            if self._since_rollover >= self.ROLLOVER_AFTER:
                await workflow.wait_condition(workflow.all_handlers_finished)
                self._rollover()

    def _rollover(self) -> None:
        # Bound scheduler history via continue_as_new, preserving queue, active
        # jobs, deadlines, counters and the round-robin position.
        self.rollover_count += 1
        self._since_rollover = 0
        workflow.continue_as_new(self._snapshot())

    def _snapshot(self) -> dict:
        def iso(dt):
            return dt.isoformat() if isinstance(dt, datetime) else dt

        return {
            "__scheduler_state": True,
            "policy": self.policy_name,
            "max_concurrency": self.max_concurrency,
            "max_per_user": self.max_per_user,
            "queue_limit": self.queue_limit,
            "workflow_config": dataclasses.asdict(self.wcfg),
            "task_queue": self.task_queue,
            "pending": {u: list(q) for u, q in self.pending.items()},
            "job_specs": {
                jid: dataclasses.asdict(spec) for jid, spec in self.job_specs.items()
            },
            "job_user": dict(self.job_user),
            "job_mode": dict(self.job_mode),
            "resume_pending": {jid: iso(dt) for jid, dt in self.resume_pending.items()},
            "running": sorted(self.running),
            "running_per_user": dict(self.running_per_user),
            "last_user": self.last_user,
            "pending_ids": sorted(self.pending_ids),
            "arrival_order": self.arrival_order,
            "admitted_total": self.admitted_total,
            "rejected_total": self.rejected_total,
            "completed_total": self.completed_total,
            "enqueued_at": {jid: iso(dt) for jid, dt in self.enqueued_at.items()},
            "deadline_by_job": {
                jid: iso(dt) for jid, dt in self.deadline_by_job.items()
            },
            "cancel_requested": dict(self.cancel_requested),
            "admission": dict(self.admission),
            "rejected_ids": dict(self.rejected_ids),
            "rollover_count": self.rollover_count,
        }

    def _restore(self, snap: dict) -> None:
        # Tolerant restore: accepts both a full rollover snapshot and a fresh-start
        # dict (empty operational state) so the same input shape is used by both
        # ensure_scheduler and continue_as_new.
        self.policy_name = snap.get("policy", "fifo")
        self.max_concurrency = snap.get("max_concurrency", 0)
        self.max_per_user = snap.get("max_per_user", 0)
        self.queue_limit = snap.get("queue_limit", 0)
        self.wcfg = (
            models.as_obj(snap.get("workflow_config"), models.WorkflowConfig)
            if snap.get("workflow_config")
            else models.WorkflowConfig()
        )
        self.task_queue = snap.get("task_queue", "")
        self.pending = {u: list(q) for u, q in snap.get("pending", {}).items()}
        self.job_specs = {
            jid: models.as_obj(spec, models.JobSpec)
            for jid, spec in snap.get("job_specs", {}).items()
        }
        self.job_user = dict(snap.get("job_user", {}))
        self.job_mode = dict(snap.get("job_mode", {}))
        self.resume_pending = {
            jid: datetime.fromisoformat(dt)
            for jid, dt in snap.get("resume_pending", {}).items()
        }
        self.running = set(snap.get("running", []))
        self.running_per_user = dict(snap.get("running_per_user", {}))
        self.last_user = snap.get("last_user")
        self.pending_ids = set(snap.get("pending_ids", []))
        # Older histories used the job ID as a tiebreaker. Keep replay stable.
        order = snap.get("arrival_order")
        self.arrival_order = dict(order) if order is not None else None
        self.admitted_total = snap.get("admitted_total", 0)
        self.rejected_total = snap.get("rejected_total", 0)
        self.completed_total = snap.get("completed_total", 0)
        self.enqueued_at = {
            jid: datetime.fromisoformat(dt)
            for jid, dt in snap.get("enqueued_at", {}).items()
        }
        self.deadline_by_job = {
            jid: datetime.fromisoformat(dt)
            for jid, dt in snap.get("deadline_by_job", {}).items()
        }
        self.cancel_requested = dict(snap.get("cancel_requested", {}))
        self.admission = dict(snap.get("admission", {}))
        self.rejected_ids = dict(snap.get("rejected_ids", {}))
        self.rollover_count = snap.get("rollover_count", 0)
        self._since_rollover = 0

    async def _grant(self, jid: str) -> None:
        try:
            await workflow.get_external_workflow_handle(jid).signal("slot_granted", jid)
        except Exception:
            # A waiting child can time out or cancel while this command is in
            # flight. Its job_done signal releases the slot exactly once.
            if jid in self.job_specs:
                raise

    async def _dispatch(self) -> None:
        # Held-slot resumes do not consume a new slot.
        for jid in list(self.resume_pending):
            if jid in self.running:
                u = self.job_user.get(jid)
                self.resume_pending.pop(jid, None)
                self.job_mode[jid] = "running"
                self.last_user = u
                await self._grant(jid)
        while True:
            chosen = self._pick_next()
            if chosen is None:
                break
            kind, user, jid = chosen
            self.last_user = user
            if kind == "resume":
                # A resume that was already granted above cannot appear here; this
                # branch re-acquires a RELEASED slot.
                self.resume_pending.pop(jid, None)
                self.running.add(jid)
                self.running_per_user[user] = self.running_per_user.get(user, 0) + 1
                self.job_mode[jid] = "running"
                await self._grant(jid)
            else:  # new
                # A child start or slot grant can yield to another Workflow Task.
                if (
                    self.arrival_order is not None
                    and jid in self.deadline_by_job
                    and self.deadline_by_job[jid] <= _now()
                ):
                    await self._expire_queued()
                    continue
                # Dequeue before starting so the loop cannot select it twice.
                self._dequeue_new(jid, user)
                self.running.add(jid)
                self.running_per_user[user] = self.running_per_user.get(user, 0) + 1
                self.job_mode[jid] = "running"
                await self._start_child(jid)

    def _dequeue_new(self, jid: str, user: str) -> None:
        # Remove a newly-dispatched job from its queue. Pure (no workflow I/O) so
        # it is unit-testable and deterministic across replay.
        q = self.pending.get(user)
        if q and jid in q:
            q.remove(jid)
            if not q:
                self.pending.pop(user, None)
        self.pending_ids.discard(jid)

    def _enqueued_at(self, jid: str) -> datetime:
        # _now() is workflow-safe but only available inside a workflow run; avoid
        # evaluating it when the timestamp is present (keeps pure picker unit-tests).
        ts = self.enqueued_at.get(jid)
        return ts if ts is not None else _now()

    def _pick_next(self) -> tuple[str, str, str] | None:
        """Pick a slot-consuming new or resumed job under FIFO or fair policy."""
        if len(self.running) >= self.max_concurrency:
            return None

        # Approved jobs keep their original admission age. Build a single
        # oldest-eligible candidate per tenant for both scheduling policies.
        eligible: dict[str, tuple[datetime, int, str, str]] = {}

        def consider(user: str, job_id: str, kind: str) -> None:
            if self.running_per_user.get(user, 0) >= self.max_per_user:
                return
            order = (self.arrival_order or {}).get(job_id, 0)
            rank = (self._enqueued_at(job_id), order, job_id, kind)
            if user not in eligible or rank < eligible[user]:
                eligible[user] = rank

        for user, pending in self.pending.items():
            for job_id in pending:
                consider(user, job_id, "new")
        for job_id in self.resume_pending:
            if job_id not in self.running and job_id in self.job_user:
                consider(self.job_user[job_id], job_id, "resume")

        if not eligible:
            return None
        if self.policy_name == "fair":
            users = sorted(eligible)
            index = bisect_right(users, self.last_user) if self.last_user else 0
            user = users[index % len(users)]
        else:
            user = min(eligible, key=eligible.__getitem__)
        _, _, job_id, kind = eligible[user]
        return kind, user, job_id
