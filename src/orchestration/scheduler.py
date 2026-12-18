"""Schedule new jobs and approval continuations within shared limits."""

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
    from .activities import record_status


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
        self.enqueued_at[spec.job_id] = workflow.now()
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
                workflow.now().isoformat(),
            )
            self._forget(spec.job_id)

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
        # min() is order-independent over the set, so this is replay-deterministic.
        dl = [
            self.deadline_by_job[jid]
            for jid in self.pending_ids
            if jid in self.deadline_by_job
        ]
        return min(dl) if dl else None

    async def _expire_queued(self) -> None:
        now = workflow.now()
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
                    workflow.now().isoformat(),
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
                received_iso=workflow.now().isoformat(),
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
        self.resume_pending.setdefault(job_id, workflow.now())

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
                workflow.now().isoformat(),
            )
            self._forget(job_id)
            return
        # dispatched (running/waiting): the child exists (or is about to). Signal it
        # directly so a cancel is not lost to the API's own signal racing the child
        # start. If the child does not exist yet, the durable cancel_requested flag
        # stops _start_child from launching it.
        if job_id in self.running or mode in ("running", "waiting"):
            ev = models.ExternalEvent(
                event_id=f"sched-cancel-{job_id}-{workflow.now().timestamp()}",
                job_id=job_id,
                event_type=models.EventType.CANCEL.value,
                payload={},
                received_iso=workflow.now().isoformat(),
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
            workflow.now().isoformat(),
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
                max(0.0, (deadline - workflow.now()).total_seconds())
                if deadline
                else None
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
                    and self.deadline_by_job[jid] <= workflow.now()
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
        # Only consult the workflow clock for a missing timestamp.
        ts = self.enqueued_at.get(jid)
        return ts if ts is not None else workflow.now()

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
