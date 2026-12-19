import asyncio
import dataclasses
from bisect import bisect_right
from datetime import datetime, timedelta, timezone

from temporalio import workflow
from temporalio.workflow import ParentClosePolicy

from src import models

from .execution import run_activity
from .job import ResearchJobWorkflow

with workflow.unsafe.imports_passed_through():
    from .activities import Activities


@workflow.defn
class SchedulerWorkflow:
    ROLLOVER_AFTER = 40

    @workflow.init
    def __init__(self, state: dict) -> None:
        self.policy_name = state.get("policy", "fifo")
        self.max_concurrency = state.get("max_concurrency", 0)
        self.max_per_user = state.get("max_per_user", 0)
        self.queue_limit = state.get("queue_limit", 0)
        self.wcfg = models.as_obj(
            state.get("workflow_config", {}), models.WorkflowConfig
        )
        self.task_queue = state.get("task_queue", "")
        self.pending = {u: list(q) for u, q in state.get("pending", {}).items()}
        self.job_specs = {
            jid: models.as_obj(spec, models.JobSpec)
            for jid, spec in state.get("job_specs", {}).items()
        }
        self.job_user = dict(state.get("job_user", {}))
        self.job_mode = dict(state.get("job_mode", {}))
        self.resume_pending = {
            jid: datetime.fromisoformat(dt)
            for jid, dt in state.get("resume_pending", {}).items()
        }
        self.running = set(state.get("running", []))
        self.running_per_user = dict(state.get("running_per_user", {}))
        self.last_user = state.get("last_user")
        self.pending_ids = set(state.get("pending_ids", []))

        # Older histories used the job ID as a tiebreaker. Keep replay stable.
        order = state.get("arrival_order")

        self.arrival_order = dict(order) if order is not None else None
        self.admitted_total = state.get("admitted_total", 0)
        self.rejected_total = state.get("rejected_total", 0)
        self.completed_total = state.get("completed_total", 0)
        self.enqueued_at = {
            jid: datetime.fromisoformat(dt)
            for jid, dt in state.get("enqueued_at", {}).items()
        }
        self.deadline_by_job = {
            jid: datetime.fromisoformat(dt)
            for jid, dt in state.get("deadline_by_job", {}).items()
        }
        self.cancel_requested = dict(state.get("cancel_requested", {}))
        self.admission = dict(state.get("admission", {}))
        self.rollover_count = state.get("rollover_count", 0)
        self._since_rollover = 0

    @workflow.signal
    async def submit(self, spec: models.JobSpec) -> None:
        spec = models.as_obj(spec, models.JobSpec)

        if spec.job_id in self.job_specs:
            self.admission[spec.job_id] = self.admission.get(spec.job_id, "admitted")

            return

        if self.admission.get(spec.job_id) == "rejected":
            await self._reject(spec.job_id, "rejected at admission")

            return

        if self.queue_limit and self._active_total() >= self.queue_limit:
            self.rejected_total += 1
            self._since_rollover += 1
            await self._reject(spec.job_id, "queue limit exceeded")

            return

        self.job_specs[spec.job_id] = spec
        self.job_user[spec.job_id] = spec.tenant_id
        self.pending.setdefault(spec.tenant_id, []).append(spec.job_id)
        self.pending_ids.add(spec.job_id)
        self.enqueued_at[spec.job_id] = workflow.now()
        self.deadline_by_job[spec.job_id] = self._deadline_of(spec)
        self.admitted_total += 1

        if self.arrival_order is not None:
            self.arrival_order[spec.job_id] = self.admitted_total

        self.admission[spec.job_id] = "admitted"
        self._bound_admission()

        # Honor a cancel that arrived before the submit signal.
        if spec.job_id in self.cancel_requested:
            await self._finish_queued(
                spec.job_id,
                models.JobState.CANCELLED,
                "cancelled before dispatch (race)",
            )

    async def _reject(self, job_id: str, reason: str) -> None:
        self.admission[job_id] = "rejected"
        self._bound_admission()

        await self._run_scheduler_activity(
            Activities.record_status, job_id, models.REJECTED_STATE, reason, "", ""
        )

    @workflow.query
    def get_admission(self, job_id: str) -> str:
        return self.admission.get(job_id, "pending")

    async def _run_scheduler_activity(self, fn, *args) -> None:
        await run_activity(self.wcfg, fn, *args)

    def _deadline_of(self, spec: models.JobSpec) -> datetime:
        if spec.deadline_iso:
            try:
                return datetime.fromisoformat(spec.deadline_iso).astimezone(
                    timezone.utc
                )

            except ValueError:
                pass

        return workflow.now() + timedelta(seconds=self.wcfg.default_deadline_seconds)

    def _next_queued_deadline(self) -> datetime | None:
        # The minimum deadline is independent of set iteration order.
        deadlines = (
            self.deadline_by_job[job_id]
            for job_id in self.pending_ids
            if job_id in self.deadline_by_job
        )

        return min(deadlines, default=None)

    async def _expire_queued(self) -> None:
        now = workflow.now()

        expired = [
            jid for jid in self.pending_ids if self.deadline_by_job.get(jid, now) <= now
        ]

        expired.sort(key=lambda jid: (self.enqueued_at.get(jid, now), jid))

        for job_id in expired:
            # A previous status write may have yielded to a cancellation.
            if job_id in self.pending_ids:
                await self._finish_queued(
                    job_id, models.JobState.TIMED_OUT, "deadline exceeded in queue"
                )

    async def _finish_queued(
        self, job_id: str, state: models.JobState, reason: str
    ) -> None:
        self._dequeue_new(job_id, self.job_user[job_id])
        self.job_mode[job_id] = "done"
        self.completed_total += 1
        self._since_rollover += 1

        await self._run_scheduler_activity(
            Activities.record_status,
            job_id,
            state.value,
            reason,
            "",
            workflow.now().isoformat(),
        )
        self._forget(job_id)

    def _bound_admission(self) -> None:
        cap = self.queue_limit + self.max_concurrency + 1000

        if len(self.admission) > cap:
            for jid in list(self.admission):
                if len(self.admission) <= cap:
                    break

                if self.admission[jid] == "rejected":
                    self.admission.pop(jid, None)

    def _forget(self, job_id: str) -> None:
        """Drop a completed job from operational state, keeping aggregate counters."""

        if self.arrival_order is not None:
            self.arrival_order.pop(job_id, None)

        if job_id in self.pending_ids:
            self._dequeue_new(job_id, self.job_user[job_id])

        self.job_specs.pop(job_id, None)
        self.job_user.pop(job_id, None)
        self.job_mode.pop(job_id, None)
        self.enqueued_at.pop(job_id, None)
        self.deadline_by_job.pop(job_id, None)
        self.resume_pending.pop(job_id, None)
        self.cancel_requested.pop(job_id, None)
        self.admission.pop(job_id, None)
        self.running.discard(job_id)

    @workflow.signal
    async def job_waiting(self, job_id: str) -> None:
        if job_id in self.running:
            self._decrement(job_id)
            self.job_mode[job_id] = "waiting"

        if job_id in self.cancel_requested:
            await self._signal_cancel(job_id, "waiting")

    async def _signal_cancel(self, job_id: str, suffix: str) -> None:
        event = models.ExternalEvent(
            event_id=f"sched-cancel-{job_id}-{suffix}",
            job_id=job_id,
            event_type=models.EventType.CANCEL.value,
            payload={},
            received_iso=workflow.now().isoformat(),
        )

        try:
            await workflow.get_external_workflow_handle(job_id).signal(
                "submit_event", event
            )
        except Exception:
            # The child can close or still be starting. Cancellation stays recorded.
            pass

    @workflow.signal
    async def job_resumed(self, job_id: str) -> None:
        # A resume signal can arrive before job_waiting.
        if self.job_user.get(job_id) is None:
            spec = self.job_specs.get(job_id)

            if spec is not None:
                self.job_user[job_id] = spec.tenant_id
            else:
                return

        self.resume_pending.setdefault(job_id, workflow.now())

    @workflow.signal
    async def job_done(self, job_id: str) -> None:
        if job_id not in self.job_specs:
            return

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
        self.cancel_requested[job_id] = "user"
        mode = self.job_mode.get(job_id)

        if job_id not in self.job_specs:
            # A later submit will observe this cancellation.
            return

        if mode == "done":
            self.cancel_requested.pop(job_id, None)

            return

        if mode is None:
            await self._finish_queued(
                job_id, models.JobState.CANCELLED, "cancelled while queued"
            )

            return

        if job_id in self.running or mode in ("running", "waiting"):
            await self._signal_cancel(job_id, str(workflow.now().timestamp()))

    @workflow.query
    def get_load(self) -> models.LoadSnapshot:
        queued_ages = [
            (workflow.now() - self.enqueued_at[jid]).total_seconds()
            for jid in self.pending_ids
            if jid in self.enqueued_at
        ]
        per_user = {u: len(q) for u, q in self.pending.items()}

        for jid, since in self.resume_pending.items():
            if jid not in self.running:
                user = self.job_user[jid]

                per_user[user] = per_user.get(user, 0) + 1
                queued_ages.append((workflow.now() - since).total_seconds())

        oldest = max(queued_ages, default=0.0)

        # A terminal status write can outlive the last execution slot.
        closing = sum(mode == "done" for mode in self.job_mode.values())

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
            active_total=self._active_total() - closing,
        )

    def _waiting_count(self) -> int:
        return sum(
            1
            for jid, mode in self.job_mode.items()
            if mode == "waiting" and jid not in self.resume_pending
        )

    def _active_total(self) -> int:
        # Keep pending status writes inside the admission limit.
        return len(self.job_specs)

    def _decrement(self, job_id: str) -> None:
        if job_id in self.running:
            self.running.discard(job_id)

            u = self.job_user.get(job_id)

            if u:
                n = self.running_per_user.get(u, 0) - 1

                if n <= 0:
                    self.running_per_user.pop(u, None)
                else:
                    self.running_per_user[u] = n

    def _dispatchable(self) -> bool:
        if any(jid in self.running for jid in self.resume_pending):
            return True

        return self._pick_next() is not None

    async def _cancel_not_started(self, job_id: str) -> None:
        if job_id in self.running:
            self._decrement(job_id)

        self.resume_pending.pop(job_id, None)
        self.cancel_requested.pop(job_id, None)
        self.admission.pop(job_id, None)
        await self._finish_queued(
            job_id, models.JobState.CANCELLED, "cancelled during dispatch"
        )

    async def _start_child(self, job_id: str) -> None:
        if job_id in self.cancel_requested:
            await self._cancel_not_started(job_id)

            return

        spec = self.job_specs[job_id]

        await workflow.start_child_workflow(
            ResearchJobWorkflow,
            args=[spec, self.wcfg],
            id=job_id,
            task_queue=self.task_queue,
            # Children must survive a scheduler rollover.
            parent_close_policy=ParentClosePolicy.ABANDON,
        )

    @workflow.run
    async def run(self, state: dict) -> None:
        await self._expire_queued()
        await self._dispatch()

        while True:
            deadline = self._next_queued_deadline()

            timeout = (
                max(0.0, (deadline - workflow.now()).total_seconds())
                if deadline
                else None
            )

            try:
                await workflow.wait_condition(
                    lambda: (
                        self._dispatchable()
                        # An earlier deadline must wake even a full scheduler.
                        or self._next_queued_deadline() != deadline
                        or self._since_rollover >= self.ROLLOVER_AFTER
                    ),
                    timeout=timeout,
                    timeout_summary="scheduler-dispatch",
                )
            except asyncio.TimeoutError:
                pass

            await self._expire_queued()
            await self._dispatch()

            if self._since_rollover >= self.ROLLOVER_AFTER:
                await workflow.wait_condition(workflow.all_handlers_finished)
                self._rollover()

    def _rollover(self) -> None:
        self.rollover_count += 1
        self._since_rollover = 0
        workflow.continue_as_new(self._snapshot())

    def _snapshot(self) -> dict:
        def iso(dt):
            return dt.isoformat() if isinstance(dt, datetime) else dt

        return {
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
            "rollover_count": self.rollover_count,
        }

    async def _grant(self, jid: str) -> None:
        try:
            await workflow.get_external_workflow_handle(jid).signal("slot_granted", jid)
        except Exception:
            # A child can close during the grant. Its completion releases the slot.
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
                self.resume_pending.pop(jid, None)
            else:
                # A child start or slot grant can yield to another Workflow Task.
                if (
                    self.arrival_order is not None
                    and jid in self.deadline_by_job
                    and self.deadline_by_job[jid] <= workflow.now()
                ):
                    await self._expire_queued()
                    continue

                self._dequeue_new(jid, user)

            self.running.add(jid)
            self.running_per_user[user] = self.running_per_user.get(user, 0) + 1
            self.job_mode[jid] = "running"

            if kind == "resume":
                await self._grant(jid)
            else:
                await self._start_child(jid)

    def _dequeue_new(self, jid: str, user: str) -> None:
        q = self.pending.get(user)

        if q and jid in q:
            q.remove(jid)

            if not q:
                self.pending.pop(user, None)

        self.pending_ids.discard(jid)

    def _enqueued_at(self, jid: str) -> datetime:
        ts = self.enqueued_at.get(jid)

        return ts if ts is not None else workflow.now()

    def _pick_next(self) -> tuple[str, str, str] | None:
        """Pick a slot-consuming new or resumed job under FIFO or fair policy."""

        if len(self.running) >= self.max_concurrency:
            return None

        # Approved jobs retain their admission age.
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
