import asyncio
import dataclasses
from datetime import datetime, timedelta, timezone

from temporalio import workflow
from temporalio.exceptions import ActivityError, FailureError

from src import models

from .execution import run_activity

# Keep network and filesystem imports outside the workflow sandbox.
with workflow.unsafe.imports_passed_through():
    from .activities import Activities


class _DeadlineExceeded(Exception):
    pass


class _Cancelled(Exception):
    pass


class _StepsExceeded(Exception):
    pass


@workflow.defn
class ResearchJobWorkflow:
    @workflow.init
    def __init__(self, spec, cfg: models.WorkflowConfig | None = None) -> None:
        self.cfg = models.as_obj(cfg, models.WorkflowConfig) or models.WorkflowConfig()
        self.state: str = models.JobState.QUEUED.value
        self.error: str = ""
        self.report: str = ""
        self.report_path: str = ""
        self.publication: str = ""
        self.pending_approval: models.ApprovalRequest | None = None
        self.approval_decision: str | None = None
        self.cancel_requested: bool = False
        self.resume_granted: bool = False
        self.dup_events: int = 0
        self.late_events: int = 0

        # A committed publication wins a cancellation race.
        self.published: bool = False
        self.terminal_transitions: int = 0
        self.steps_executed: int = 0
        self.event_results: dict = {}
        self._deadline: datetime | None = None
        self.approvals: list = []
        self.phase: int = 0
        self.papers: list = []
        self.review_search_round: int = 0
        self._events_since_continue: int = 0
        self.literature: dict = {}

        # Temporal may deliver signals before run() starts.
        if isinstance(spec, dict) and spec.get("__job_snapshot"):
            self._restore_snapshot(models.as_obj(spec, models.JobSnapshot))
        else:
            self.spec = models.as_obj(spec, models.JobSpec)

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
        if event.job_id != self.spec.job_id:
            return

        # Duplicate signals also add history entries.
        self._events_since_continue += 1

        if event.event_id in self.event_results:
            self.dup_events += 1

            return

        result = {
            "event_id": event.event_id,
            "event_type": event.event_type,
            "state_before": self.state,
            "state_after": self.state,
        }

        if self.state in models.TERMINAL_STATES:
            outcome = "ignored_terminal"
        elif event.event_type == models.EventType.CANCEL:
            self.cancel_requested = True
            outcome = "cancel_requested"
        elif event.event_type == models.EventType.APPROVAL:
            approval_id = event.payload.get("approval_id")
            decision = event.payload.get("decision")

            result.update(approval_id=approval_id, decision=decision)
            outcome = self._decide(event, approval_id, decision)
        else:
            outcome = "logged"

        self.event_results[event.event_id] = {**result, "outcome": outcome}

        if len(self.event_results) > self.cfg.max_events_per_job:
            del self.event_results[next(iter(self.event_results))]

    def _awaiting_approval(self) -> bool:
        return (
            self.state == models.JobState.WAITING_EVENT
            and self.pending_approval is not None
            and self.approval_decision is None
            and not self.cancel_requested
        )

    def _decide(self, event, approval_id, decision) -> str:
        # A premature approval remains invalid after delayed delivery.
        if (
            self._awaiting_approval()
            and event.awaiting_approval is not False
            and approval_id == self.pending_approval.approval_id
            and decision in ("approve", "reject")
        ):
            self.approval_decision = decision
            self.approvals.append({"approval_id": approval_id, "decision": decision})

            return "approved" if decision == "approve" else "rejected"

        self.late_events += 1

        return "ignored_decision_fixed" if self.approval_decision else "late_approval"

    @workflow.signal
    async def slot_granted(self, job_id: str) -> None:
        if job_id == self.spec.job_id:
            self.resume_granted = True

    @workflow.query
    def get_report(self) -> str:
        """Expose the actual draft for review before any publication occurs."""

        return self.report

    @workflow.query
    def get_status(self) -> models.JobStatus:
        exhausted = self.literature.get("search_budget_exhausted")
        verdict = ""

        if exhausted is not None:
            verdict = "limited" if exhausted else "ready"

        return models.JobStatus(
            job_id=self.spec.job_id,
            tenant_id=self.spec.tenant_id,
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
            job_class=self.spec.job_class,
            priority=self.spec.priority,
            error=self.error,
            created_iso=self.spec.created_iso,
            deadline_iso=self._deadline.isoformat() if self._deadline else "",
            report_path=self.report_path,
            publication=self.publication,
            pending_approval_id=self.pending_approval.approval_id
            if self.pending_approval
            else "",
            awaiting_approval=self._awaiting_approval(),
            approvals=list(self.approvals),
            dup_events=self.dup_events,
            late_events=self.late_events,
            cancel_requested=self.cancel_requested,
            published=self.published,
            terminal_transitions=self.terminal_transitions,
            steps_executed=self.steps_executed,
            run_id=workflow.info().run_id,
            related_work_verdict=verdict,
            related_work_reason=self.literature.get("reason", "") if verdict else "",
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
            search_budget_exhausted=bool(exhausted),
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
        # Cancellation wins if the deadline also expired.
        if self.cancel_requested:
            raise _Cancelled()

        self._check_deadline()

    def _count_step(self) -> None:
        if self.steps_executed >= self.cfg.max_steps:
            raise _StepsExceeded()

        self.steps_executed += 1

    def _delay(self, job_class: str) -> float:
        c = self.cfg

        if job_class == models.JobClass.LONG.value:
            return c.delay_long_max

        return c.delay_short_max

    def _publish_delay(self, delay: float) -> float:
        pub = self.cfg.publish_delay_max

        return pub if pub > 0 else delay

    async def _exec(self, fn, *args):
        return await run_activity(self.cfg, fn, *args)

    async def _notify_parent(self, signal_name: str) -> None:
        parent = workflow.info().parent

        if parent is None:
            return

        job_id = self.spec.job_id
        scheduler = workflow.get_external_workflow_handle(parent.workflow_id)
        completion = signal_name == "job_done"

        for attempt, delay in enumerate((0, 1, 2), start=1):
            if delay:
                await asyncio.sleep(delay)

                if not completion:
                    self._check_boundary()

            try:
                await scheduler.signal(signal_name, job_id)

                return

            except FailureError as exc:
                # Older histories continued immediately after a failed signal.
                if not workflow.patched("retry-scheduler-signals"):
                    return

                workflow.logger.warning(
                    "Signal to scheduler %s failed for %s on job %s (attempt %d): %s",
                    parent.workflow_id,
                    signal_name,
                    job_id,
                    attempt,
                    exc,
                )

                if not completion:
                    self._check_boundary()

        if not completion:
            raise RuntimeError(f"Could not deliver {signal_name} to the scheduler")

        await self._exec(Activities.defer_completion, job_id, parent.workflow_id)

    async def _step_boundary_pause(self) -> None:
        # S8 interrupts the worker during this durable pause.
        delay = self.cfg.step_boundary_delay_seconds

        if delay > 0:
            await asyncio.sleep(delay)

    @workflow.run
    async def run(self, spec, cfg: models.WorkflowConfig | None = None) -> str:
        fresh = self.state == models.JobState.QUEUED

        if fresh:
            try:
                if self.spec.deadline_iso:
                    self._deadline = datetime.fromisoformat(
                        self.spec.deadline_iso
                    ).astimezone(timezone.utc)
                else:
                    self._deadline = workflow.now() + timedelta(
                        seconds=self.cfg.default_deadline_seconds
                    )
            except ValueError:
                # Use the recorded default for malformed legacy deadlines.
                self._deadline = workflow.now() + timedelta(
                    seconds=self.cfg.default_deadline_seconds
                )

            self.state = models.JobState.RUNNING.value

        delay = self._delay(self.spec.job_class)

        try:
            if fresh:
                await self._exec(
                    Activities.record_status,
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
                f"max steps exceeded ({self.cfg.max_steps})",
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
        self.terminal_transitions += 1

        try:
            await self._exec(
                Activities.record_status,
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
            await self._notify_parent("job_done")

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

                if approval == models.JobState.FAILED.value:
                    self.error = "draft rejected by approver"

                    return models.JobState.FAILED.value

                self.phase = self._PHASE_SAVE
            elif self.phase == self._PHASE_SAVE:
                self._maybe_continue()
                self._check_boundary()
                self._count_step()
                self.report_path = await self._exec(
                    Activities.save_report_step,
                    self.spec.job_id,
                    self.spec.tenant_id,
                    self.report,
                )
                self.phase = self._PHASE_PUBLISH
            elif self.phase == self._PHASE_PUBLISH:
                self._maybe_continue()
                self._check_boundary()
                self._count_step()

                pub = await self._exec(
                    Activities.publish_step,
                    self.spec.job_id,
                    self.spec.tenant_id,
                    self.report,
                    self._publish_delay(delay),
                )

                self.publication = pub.get("publication_id", "")
                self.published = True

                return models.JobState.SUCCEEDED.value

            else:
                raise _StepsExceeded()

    def _maybe_continue(self) -> None:
        if self._events_since_continue >= self.cfg.max_events_per_job:
            workflow.continue_as_new(
                {**dataclasses.asdict(self._snapshot_obj()), "__job_snapshot": True}
            )

    async def _literature_main(self, delay: float) -> None:
        while self.phase < self._PHASE_APPROVAL:
            self._maybe_continue()
            self._check_boundary()
            self._count_step()

            if self.phase == self._PHASE_PLAN:
                self.literature = await self._exec(
                    Activities.literature_step, self.spec, "plan_search", {}, delay
                )
                await self._step_boundary_pause()
                self.phase = self._PHASE_SEARCH
            elif self.phase == self._PHASE_SEARCH:
                found = await self._exec(
                    Activities.search_step,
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
                    Activities.literature_step,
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
                    self.cfg.review_search_max_rounds,
                    self.spec.max_loop_iterations - 1,
                )

                if review["action"] == "search_more" and self.review_search_round < cap:
                    self.review_search_round += 1
                    self.literature["queries"] = review["queries"][
                        : self.cfg.review_search_max_queries
                    ]
                    self.phase = self._PHASE_SEARCH
                else:
                    limited = review["action"] == "search_more"

                    self.literature["search_budget_exhausted"] = limited
                    self.phase = self._PHASE_OUTLINE
            elif self.phase == self._PHASE_OUTLINE:
                self.literature["outline"] = await self._exec(
                    Activities.literature_step,
                    self.spec,
                    "outline_summary",
                    self.literature,
                    delay,
                )
                self.phase = self._PHASE_SUMMARIZE
            elif self.phase == self._PHASE_SUMMARIZE:
                self.report = await self._exec(
                    Activities.literature_step,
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
            literature=dict(self.literature),
            cfg=dataclasses.asdict(self.cfg),
            phase=self.phase,
            papers=[dataclasses.asdict(p) for p in self.papers],
            review_search_round=self.review_search_round,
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
            seen_events=list(self.event_results),
            event_results=dict(self.event_results),
            dup_events=self.dup_events,
            late_events=self.late_events,
            published=self.published,
            terminal_transitions=self.terminal_transitions,
            steps_executed=self.steps_executed,
        )

    def _restore_snapshot(self, snap: models.JobSnapshot) -> None:
        if snap.cfg:
            self.cfg = models.as_obj(snap.cfg, models.WorkflowConfig)

        self.spec = models.as_obj(snap.spec, models.JobSpec)
        self.literature = dict(snap.literature)
        self.phase = snap.phase
        self.papers = [models.as_obj(p, models.Paper) for p in snap.papers]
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
        # JSON object keys may be sorted during serialization.
        self.event_results = {eid: snap.event_results[eid] for eid in snap.seen_events}
        self.dup_events = snap.dup_events
        self.late_events = snap.late_events
        self.published = snap.published
        self.terminal_transitions = snap.terminal_transitions
        self.steps_executed = snap.steps_executed
        self._events_since_continue = 0

    def _ensure_pending_approval(self) -> models.ApprovalRequest:
        # Approval IDs must survive history rollover.
        if self.pending_approval is None:
            self.pending_approval = models.ApprovalRequest(
                approval_id=f"{self.spec.job_id}:approval:1",
                job_id=self.spec.job_id,
                draft_summary=self.report[:200],
                created_iso=workflow.now().isoformat(),
            )

        return self.pending_approval

    async def _await_approval(self) -> str:
        # A resumed run may already have a decision.
        if self.approval_decision is None and not self.cancel_requested:
            self.state = models.JobState.WAITING_EVENT.value
            self._ensure_pending_approval()
            await self._exec(
                Activities.record_status,
                self.spec.job_id,
                models.JobState.WAITING_EVENT.value,
                "",
                "",
                "",
                workflow.info().run_id,
                dataclasses.asdict(self.get_status()),
                self.report,
            )
            await self._notify_parent("job_waiting")

            remaining = self._remaining().total_seconds()

            if remaining <= 0:
                raise _DeadlineExceeded()

            try:
                await workflow.wait_condition(
                    lambda: self.approval_decision is not None
                    or self.cancel_requested
                    or self._events_since_continue >= self.cfg.max_events_per_job,
                    timeout=remaining,
                    timeout_summary="wait-for-approval",
                )
            except asyncio.TimeoutError:
                raise _DeadlineExceeded() from None

            self._maybe_continue()

        self._check_boundary()

        if self.approval_decision != "approve":
            return models.JobState.FAILED.value

        self.state = models.JobState.RUNNING.value
        await self._exec(
            Activities.record_status,
            self.spec.job_id,
            models.JobState.RUNNING.value,
            "",
            "",
            "",
        )
        await self._notify_parent("job_resumed")

        remaining = self._remaining().total_seconds()

        if remaining <= 0:
            raise _DeadlineExceeded()

        if workflow.info().parent is not None:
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
