"""Run one literature review through approval, saving and publication."""

import asyncio
import dataclasses
from datetime import datetime, timedelta, timezone

from temporalio import workflow
from temporalio.exceptions import ActivityError

from src import models

from .execution import run_activity

# Keep network and filesystem imports outside the workflow sandbox.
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
        return self._deadline - workflow.now()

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
        return await run_activity(self._cfg(), fn, *args)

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
                    self._deadline = workflow.now() + timedelta(
                        seconds=self._cfg().default_deadline_seconds
                    )
            except ValueError:
                # Use the recorded default for malformed legacy deadlines.
                self._deadline = workflow.now() + timedelta(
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
                    workflow.now().isoformat(),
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
                workflow.now().isoformat(),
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
                created_iso=workflow.now().isoformat(),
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
                    lambda: self.approval_decision is not None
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
