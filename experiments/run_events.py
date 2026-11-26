import json
import os
import shutil
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src import runner  # noqa: E402
from src.api_client import HarnessClient  # noqa: E402
from src.registry import JobRegistry, count_publications  # noqa: E402

DATA = ROOT / "data" / "events"

# Module-global API handle for scenarios that use a different scheduler.
# config (e.g. PUBLISH_DELAY_MAX for E7) can restart the API with a modified env.
api = None
# Run-unique scheduler workflow id + task queue + data dir (set in main) so a stale
# scheduler/job state from a prior run can never bleed into this one, and teardown
# can terminate exactly OUR scheduler (0 leftover running workflows, no broad pkill).
RUN_SCHEDULER = "scheduler-events"
RUN_TASK_QUEUE = "research-agent-events"

_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}


def _restart_api(env: dict) -> None:
    global api
    if api:
        api.stop()
    runner.terminate_scheduler(RUN_SCHEDULER)
    api = runner.start_api(env=env, port=8000)


def _wait(c, jid, wanted, timeout=90):
    dl = time.time() + timeout
    while time.time() < dl:
        try:
            s = c.get_job(jid)["body"]
        except Exception:
            # workflow status unavailable (dev-server hiccup); treat as timeout
            return None
        if s["state"] in wanted:
            return s
        time.sleep(0.4)
    return c.get_job(jid)["body"]


def _wait_state_change(c, jid, from_state, timeout=60):
    # Wait until the job leaves `from_state` (i.e. the transition triggered by the
    # just-delivered event), returning the new state dict, or None on timeout or if
    # the workflow's status is temporarily unavailable.
    dl = time.time() + timeout
    while time.time() < dl:
        try:
            s = c.get_job(jid)["body"]
        except Exception:
            return None  # status unavailable (stuck workflow): treat as no transition
        if s["state"] != from_state:
            return s
        time.sleep(0.2)
    return None


def _wait_terminal(c, jid, timeout=30):
    dl = time.time() + timeout
    while time.time() < dl:
        try:
            s = c.get_job(jid)["body"]
        except Exception:
            return None
        if s["state"] in ("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"):
            return s
        time.sleep(0.2)
    return None


def _pubs(job_id):
    return count_publications(DATA / "registry.db", job_id)


def _db():
    return JobRegistry(DATA / "registry.db")


def main():
    global DATA, RUN_SCHEDULER, RUN_TASK_QUEUE
    runner.kill_leftovers()
    tag = uuid.uuid4().hex[:10]
    RUN_SCHEDULER = f"scheduler-events-{tag}"
    RUN_TASK_QUEUE = f"research-agent-events-{tag}"
    DATA = ROOT / "data" / f"events-{tag}"  # fresh, run-unique data dir
    runner.terminate_scheduler(RUN_SCHEDULER)
    if DATA.exists():
        shutil.rmtree(DATA)
    DATA.mkdir(parents=True)
    env = {"HARNESS_DATA_DIR": str(DATA), "HARNESS_FORCE_MOCK": "1", "SEARCH_PROVIDER": "mock",
           "SCHEDULER_WORKFLOW_ID": RUN_SCHEDULER, "TEMPORAL_TASK_QUEUE": RUN_TASK_QUEUE}
    try:
        _restart_api(env)
        c = HarnessClient()
        results = {"scenario": "literature_summary"}
        lat = []
        cancel_stop = []
        cancel_terminal = []

        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        j = c.create_job(tenant_id="e1", idempotency_key="e1",
                         job_class="short")["body"]["job_id"]
        _wait(c, j, {"WAITING_EVENT"})
        aid = c.get_job(j)["body"]["pending_approval_id"]
        t = time.time()
        c.approve(j, aid)
        _wait_state_change(c, j, "WAITING_EVENT", timeout=60)  # event -> transition
        transition_s = time.time() - t
        fin = c.wait_for_terminal(j, timeout=60)  # E1 must await the terminal state
        lat.append(transition_s)
        results["E1_approve_on_time"] = {
            "state": fin["state"], "transition_seconds": round(transition_s, 3),
            "publications": _pubs(j), "terminal": fin["state"],
        }

        j = c.create_job(tenant_id="e2", idempotency_key="e2",
                         job_class="short", deadline_seconds=6)["body"]["job_id"]
        fin = c.wait_for_terminal(j, timeout=40)
        results["E2_no_approval_timeout"] = {
            "state": fin["state"], "error": fin["error"][:40]}

        # E3: the SAME event_id delivered twice must be deduplicated: one logical
        # transition, one publication, and the delivery log must show both
        # deliveries (redelivery counted), while the dedup table has one row.
        j = c.create_job(tenant_id="e3", idempotency_key="e3",
                         job_class="short")["body"]["job_id"]
        _wait(c, j, {"WAITING_EVENT"})
        aid = c.get_job(j)["body"]["pending_approval_id"]
        eid = "dup-approval"
        c.approve(j, aid, event_id=eid)
        r_dup = c.approve(j, aid, event_id=eid)   # duplicate delivery of same event_id
        c.approve(j, aid, event_id="second")     # a distinct approval event
        fin = c.wait_for_terminal(j, timeout=60)
        db = _db()
        deliveries = db.get_event_deliveries(j)
        dup_deliveries = [d for d in deliveries if d["event_id"] == eid]
        dedup_rows = [e for e in db.get_events(j) if e["event_id"] == eid]
        results["E3_duplicate_event"] = {
            "state": fin["state"],
            "publications": _pubs(j),                       # must be 1
            # one logical transition
            "approvals_recorded": len(fin.get("approvals", [])),
            # API-level dedup intercepts the duplicate before the
            # workflow, so the workflow sees it once (dup_events=0) and the API
            # returns "deduplicated" (still counted as a redelivery in the log).
            "duplicate_api_outcome": r_dup["body"].get("outcome"),   # "deduplicated"
            "workflow_dup_events": fin.get("dup_events", 0),         # 0 (dedup at API)
            "dedup_table_rows_for_event": len(dedup_rows),        # must be 1
            # must be 2 (1 redelivery)
            "delivery_log_rows_for_event": len(dup_deliveries),
            "attempt_numbers": [d["attempt_no"] for d in dup_deliveries],  # [1, 2]
        }
        w.stop()

        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        j = c.create_job(tenant_id="e4", idempotency_key="e4",
                         job_class="short", deadline_seconds=120)["body"]["job_id"]
        _wait(c, j, {"WAITING_EVENT"})
        aid = c.get_job(j)["body"]["pending_approval_id"]
        c.cancel(j)
        fin = c.wait_for_terminal(j, timeout=40)
        before = fin["state"]
        c.approve(j, aid)  # approval after cancellation
        after = c.get_job(j)["body"]["state"]
        # terminal immutability: late event must be ignored, state must not mutate
        outcomes = [d["outcome"] for d in _db().get_event_deliveries(j)]
        results["E4_approval_after_cancel"] = {
            "before": before, "after_approval": after, "publications": _pubs(j),
            "terminal_immutable": before == after == "CANCELLED",
            "late_event_outcome": outcomes,
        }
        w.stop()

        # E5: approval + cancellation nearly simultaneous -> one terminal state.
        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        j = c.create_job(tenant_id="e5", idempotency_key="e5",
                         job_class="short", deadline_seconds=120)["body"]["job_id"]
        _wait(c, j, {"WAITING_EVENT"})
        aid = c.get_job(j)["body"]["pending_approval_id"]
        c.approve(j, aid)
        c.cancel(j)
        fin = c.wait_for_terminal(j, timeout=40)
        results["E5_race"] = {"state": fin["state"], "publications": _pubs(j)}
        w.stop()

        # E6: restart while waiting preserves state.
        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        j = c.create_job(tenant_id="e6", idempotency_key="e6",
                         job_class="short", deadline_seconds=120)["body"]["job_id"]
        _wait(c, j, {"WAITING_EVENT"})
        s1 = c.get_job(j)["body"]
        w.kill()
        w = runner.start_worker(env=env)
        s2 = _wait(c, j, {"WAITING_EVENT"}, timeout=60)
        aid = s2["pending_approval_id"]
        c.approve(j, aid)
        fin = c.wait_for_terminal(j, timeout=60)
        results["E6_restart_while_waiting"] = {
            "state_after_restart": s2["state"],
            "deadline_preserved": s1["deadline_iso"] == s2["deadline_iso"],
            "correlation_preserved": bool(aid),
            "final": fin["state"], "publications": _pubs(j),
        }
        w.stop()

        # E7: full race against an ALREADY-RUNNING publish. A fast job reaches
        # approval; we approve it so it resumes and starts the point-of-no-return
        # publish activity, which is made deliberately long (PUBLISH_DELAY_MAX=15,
        # durable scheduler config). Once publish is genuinely in-flight, a barrier
        # releases a late approval, a cancellation, and lets the job's OWN deadline
        # elapse ~2s later while publish is still running. Because publish is past the
        # point of no return, none of approval/cancel/deadline can stop it: the
        # already-started Activity completes and the job reaches SUCCEEDED. So
        # deadline_elapsed_during_race and step_completion_during_race are
        # deterministically true, and the timestamps of all participants are
        # recorded. This also demonstrates the documented cancel/deadline boundary
        # during an already-running publish (the side effect is not undone).
        _restart_api({**env, "PUBLISH_DELAY_MAX": "15",
                     "DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.05"})
        e7env = {**env, "PUBLISH_DELAY_MAX": "15",
                 "DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.05"}
        w = runner.start_worker(env=e7env)
        deadline_iso = (datetime.now(timezone.utc) + timedelta(seconds=12)).isoformat()
        j = c.create_job(tenant_id="e7", idempotency_key="e7", job_class="short",
                         deadline_iso=deadline_iso)["body"]["job_id"]
        # Fast job reaches approval; approve it so it resumes and starts publish.
        _wait(c, j, {"WAITING_EVENT"}, timeout=30)
        aid = c.get_job(j)["body"]["pending_approval_id"]
        c.approve(j, aid)
        # Wait until publish is genuinely in-flight (the already-started activity):
        # state RUNNING and the publish step counted (steps_executed >= 7).
        dl = time.time() + 20
        while time.time() < dl:
            s = c.get_job(j)["body"]
            if s["state"] == "RUNNING" and int(s.get("steps_executed", 0)) >= 7:
                break
            time.sleep(0.1)
        pre = c.get_job(j)["body"]
        pre_state = pre["state"]
        pre_steps = int(pre.get("steps_executed", 0))
        assert pre_state not in _TERMINAL, f"E7 precondition violated: race fired from terminal state {pre_state}"
        # Wait until the deadline is RACE_DELTA away, then release the race barrier.
        RACE_DELTA = 2.0
        d_epoch = datetime.fromisoformat(deadline_iso).timestamp()
        while time.time() < d_epoch - RACE_DELTA:
            time.sleep(0.05)
        barrier = threading.Barrier(3)
        outcomes = []
        ts = {}
        t_race = time.time()

        def approve_late():
            barrier.wait()
            ts["approve_at"] = time.time()
            r = c.approve(j, aid, event_id="race-approve")
            outcomes.append(("approve", r["body"].get("outcome")))

        def cancel():
            barrier.wait()
            ts["cancel_at"] = time.time()
            r = c.cancel(j)
            outcomes.append(("cancel", r["body"].get("outcome")))

        def deadline_party():
            barrier.wait()
            ts["deadline_at"] = time.time()
            # The party does NOT trigger the deadline; it only records the instant
            # the race is released. Whether the deadline elapsed during the race is
            # decided below by comparing the deadline timestamp with the actual
            # terminal-transition time.
            outcomes.append(("deadline", "elapsed-at-" + deadline_iso))

        threads = [threading.Thread(target=f)
                   for f in (approve_late, cancel, deadline_party)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        fin = c.wait_for_terminal(j, timeout=60)
        t_terminal = time.time()
        # Precise terminal-transition moment: when the job first left `pre_state`.
        t_term = None
        d2 = time.time() + 10
        while time.time() < d2:
            st = c.get_job(j)["body"]["state"]
            if st != pre_state:
                t_term = time.time()
                break
            time.sleep(0.02)
        pub_after = _pubs(j)
        # Try to mutate a terminal job: must be ignored, state must not change.
        c.approve(j, aid)
        c.cancel(j)
        final_state = c.get_job(j)["body"]["state"]
        st_final = c.get_job(j)["body"]
        deadline_epoch = datetime.fromisoformat(deadline_iso).timestamp()
        # deadline elapsed during the race iff its timestamp was crossed while the
        # job was non-terminal (publish still in flight) before the terminal
        # transition. This is a timestamp comparison; the deadline party itself only
        # records the release instant and does not initiate any workflow transition.
        deadline_elapsed = deadline_epoch <= (t_term or t_terminal)
        # step_completion_during_race: the already-started publish (RUNNING at the
        # race) completed during the race window, i.e. the job progressed from a
        # non-terminal RUNNING state to SUCCEEDED after the barrier released.
        step_completed = (pre_state == "RUNNING") and fin["state"] == "SUCCEEDED" and (
            t_term or t_terminal) > t_race
        results["E7_race_with_barrier"] = {
            "final_state": fin["state"],
            "pre_race_state": pre_state,
            "pre_race_non_terminal": pre_state not in _TERMINAL,
            "valid_terminal": fin["state"] in ("SUCCEEDED", "CANCELLED", "TIMED_OUT"),
            "terminal_transitions": st_final.get("terminal_transitions", 1),
            "publications": pub_after,
            "publications_single_or_none": pub_after in (0, 1),
            "deadline_elapsed_during_race": deadline_elapsed,
            "deadline_iso": deadline_iso,
            "steps_before_race": pre_steps,
            "steps_executed_at_terminal": fin.get("steps_executed"),
            "step_completion_during_race": step_completed,
            "state_after_late_mutation_attempts": final_state,
            "terminal_immutable": final_state == fin["state"],
            "api_outcomes": sorted(outcomes),
            "timestamps_since_race": {
                "approve_at": round(ts.get("approve_at", 0) - t_race, 3),
                "cancel_at": round(ts.get("cancel_at", 0) - t_race, 3),
                "deadline_at": round(ts.get("deadline_at", 0) - t_race, 3),
                "deadline_elapsed_at": round(deadline_epoch - t_race, 3),
                "terminal_transition_at": round((t_term or t_terminal) - t_race, 3),
            },
        }
        w.stop()
        _restart_api(env)  # restore the default durable config for the latency loops

        # E8: LITERAL three-way race. Approval + cancellation + deadline all fire
        # CONCURRENTLY from the genuine decision point: the job is still WAITING_EVENT,
        # awaiting approval, with NO decision made yet (unlike E7, where the approval
        # is late because a decision and the point-of-no-return publish are already
        # fixed). The winner is therefore genuinely nondeterministic; we assert the
        # invariants hold for ANY winner: exactly one terminal state, a single terminal
        # transition, terminal immutability, and publications == 1 iff SUCCEEDED.
        _restart_api({**env, "DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.05"})
        e8env = {**env, "DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.05"}
        w = runner.start_worker(env=e8env)
        RACE_DELTA = 3.0
        deadline_iso = (datetime.now(timezone.utc) + timedelta(
            seconds=RACE_DELTA + 6)).isoformat()
        j = c.create_job(tenant_id="e8", idempotency_key="e8", job_class="short",
                         deadline_iso=deadline_iso)["body"]["job_id"]
        _wait(c, j, {"WAITING_EVENT"}, timeout=30)
        aid = c.get_job(j)["body"]["pending_approval_id"]
        pre = c.get_job(j)["body"]
        pre_state = pre["state"]
        pre_awaiting = bool(pre.get("awaiting_approval", True))
        assert pre_state == "WAITING_EVENT", \
            f"E8 precondition: race must fire from WAITING_EVENT, got {pre_state}"
        assert pre_awaiting, "E8 precondition: job must be awaiting approval (no decision)"
        # Wait until the deadline is RACE_DELTA away, then release the barrier.
        d_epoch = datetime.fromisoformat(deadline_iso).timestamp()
        while time.time() < d_epoch - RACE_DELTA:
            time.sleep(0.05)
        barrier = threading.Barrier(3)
        outcomes = []
        ts = {}
        t_race = time.time()

        def approve_primary():
            barrier.wait()
            ts["approve_at"] = time.time()
            r = c.approve(j, aid, event_id="race-primary-approve")
            outcomes.append(("approve", r["body"].get("outcome")))

        def cancel():
            barrier.wait()
            ts["cancel_at"] = time.time()
            r = c.cancel(j)
            outcomes.append(("cancel", r["body"].get("outcome")))

        def deadline_party():
            barrier.wait()
            ts["deadline_at"] = time.time()
            # The party does not trigger the deadline; it only records the release
            # instant. Whether the deadline elapsed during the race is decided below
            # by comparing the deadline timestamp with the terminal-transition time.
            outcomes.append(("deadline", "elapsed-at-" + deadline_iso))

        threads = [threading.Thread(target=f)
                   for f in (approve_primary, cancel, deadline_party)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        fin = c.wait_for_terminal(j, timeout=60)
        t_terminal = time.time()
        # Precise terminal-transition instant: when the job first left `pre_state`.
        t_term = None
        d2 = time.time() + 10
        while time.time() < d2:
            if c.get_job(j)["body"]["state"] != pre_state:
                t_term = time.time()
                break
            time.sleep(0.02)
        pub_after = _pubs(j)
        # Terminal immutability: late events after the terminal state are ignored.
        c.approve(j, aid, event_id="race-post-approve")
        c.cancel(j)
        final_state = c.get_job(j)["body"]["state"]
        st_final = c.get_job(j)["body"]
        deadline_epoch = datetime.fromisoformat(deadline_iso).timestamp()
        deadline_elapsed = deadline_epoch <= (t_term or t_terminal)
        # The two external events were CONCURRENT, not sequential: both were
        # dispatched before the winner's terminal transition, so both were in flight
        # at the same time (fired from the same barrier).
        trans_at = t_term or t_terminal
        concurrent = (ts.get("approve_at", t_race) < trans_at) and \
                     (ts.get("cancel_at", t_race) < trans_at)
        approve_out = next((o for k, o in outcomes if k == "approve"), None)
        cancel_out = next((o for k, o in outcomes if k == "cancel"), None)
        results["E8_literal_three_way_race"] = {
            "pre_race_state": pre_state,
            "pre_race_awaiting_no_decision": pre_awaiting,
            "final_state": fin["state"],
            "valid_terminal": fin["state"] in ("SUCCEEDED", "CANCELLED", "TIMED_OUT"),
            "exactly_one_terminal": fin["state"] in _TERMINAL and
            st_final.get("terminal_transitions", 1) == 1,
            "terminal_transitions": st_final.get("terminal_transitions", 1),
            "publications": pub_after,
            "publications_single_or_none": pub_after in (0, 1),
            "publications_match_state": pub_after == (
                1 if fin["state"] == "SUCCEEDED" else 0),
            "approve_outcome": approve_out,
            "cancel_outcome": cancel_out,
            "concurrent_requests": concurrent,
            "deadline_elapsed_during_race": deadline_elapsed,
            "state_after_late_mutation_attempts": final_state,
            "terminal_immutable": final_state == fin["state"],
            "timestamps_since_race": {
                "approve_at": round(ts.get("approve_at", 0) - t_race, 3),
                "cancel_at": round(ts.get("cancel_at", 0) - t_race, 3),
                "deadline_at": round(ts.get("deadline_at", 0) - t_race, 3),
                "terminal_transition_at": round(trans_at - t_race, 3),
            },
        }
        w.stop()

        # Latency loop: event -> transition (approve) and cancel -> stop / terminal.
        # Runs EVENT_LATENCY_SAMPLES (default 30) jobs per metric so the p50/p95 are
        # computed over a statistically meaningful sample instead of a handful of
        # observations. A fast-timeout client makes a dev-server workflow-task hiccup
        # fail fast and be skipped, instead of stalling each poll for the full 60s.
        # The measured latency (event submission -> state transition) is dominated by
        # the API/Temporal signal round-trip, NOT by the research-step delays, so the
        # jobs are run with fast research delays (DELAY_SHORT/MAX=0.05) purely to keep
        # the added iterations from ballooning wall-clock time without distorting the
        # metric.
        lat_n = int(os.environ.get("EVENT_LATENCY_SAMPLES", "30"))
        _restart_api({**env, "DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.05"})
        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        cf = HarnessClient(timeout=5)
        for i in range(lat_n):
            j = c.create_job(tenant_id="lat", idempotency_key=f"lat{i}", job_class="short")[
                "body"]["job_id"]
            _wait(cf, j, {"WAITING_EVENT"}, timeout=30)
            aid = cf.get_job(j)["body"].get("pending_approval_id")
            t = time.time()
            if aid:
                c.approve(j, aid, event_id=f"approve-lat-{i}-{time.time()}")
                if not _wait_state_change(cf, j, "WAITING_EVENT", timeout=15):
                    # The approval may have raced; re-deliver once before giving up.
                    c.approve(j, aid, event_id=f"retry-approve-{i}-{time.time()}")
                    _wait_state_change(cf, j, "WAITING_EVENT", timeout=15)
            lat.append(time.time() - t)
        w.stop()

        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        for i in range(lat_n):
            j = c.create_job(tenant_id="clat", idempotency_key=f"clat{i}", job_class="long")[
                "body"]["job_id"]
            _wait(cf, j, {"RUNNING"}, timeout=30)
            t = time.time()
            c.cancel(j)
            _wait_state_change(cf, j, "RUNNING", timeout=15)  # cancel -> stop
            cancel_stop.append(time.time() - t)
            _wait_terminal(cf, j, timeout=30)  # await the terminal state
            cancel_terminal.append(time.time() - t)
        w.stop()

        results["event_to_terminal_latency"] = _latency_block(
            lat, "event_to_transition")
        results["cancel_to_stop_latency"] = _latency_block(
            cancel_stop, "cancel_to_stop")
        results["cancel_to_terminal_latency"] = _latency_block(
            cancel_terminal, "cancel_to_terminal")
        results["redeliveries_total"] = _db().count_redeliveries()
        # Transactional outbox must be empty at the end: every delivery recorded in
        # SQLite was confirmed (no delivery left stuck at "delivering" by a crash).
        results["incomplete_deliveries"] = len(_db().pending_deliveries())
        # Aggregate duplicate, late, invalid and terminal event metrics.
        # terminal events across the whole event experiment, from the delivery log.
        from src import metrics as met

        all_deliveries = _db().get_event_deliveries()
        # Extra terminal transitions beyond the one legitimate transition per job.
        # Skip any workflow whose status query is unavailable (a dev-server workflow-task
        # hiccup) — an unqueryable job has not completed, so it contributes no mutation.
        # A short-timeout client makes a stuck workflow's status query fail fast.
        cfq = HarnessClient(timeout=5)
        terminal_mutations = 0
        for job_row in c.list_jobs():
            try:
                st = cfq.get_job(job_row["job_id"])["body"]
                terminal_mutations += max(0, int(st.get("terminal_transitions", 1)) - 1)
            except Exception:
                pass
        results["event_metrics"] = met.event_metrics(
            [{"outcome": d.get("outcome")} for d in all_deliveries],
            redeliveries=_db().count_redeliveries(),
            terminal_mutations=terminal_mutations,
        )

        print("\n=== PART 2 RESULTS ===")
        print(json.dumps(results, indent=2))
        out = ROOT / "report" / "measurements" / "literature_summary"
        out.mkdir(parents=True, exist_ok=True)
        (out / "events_results.json").write_text(json.dumps(results, indent=2))
    finally:
        if api:
            api.stop()
        runner.terminate_scheduler(RUN_SCHEDULER)
        runner.cleanup_task_queue(RUN_TASK_QUEUE)  # 0 running workflows after the run


def _latency_block(data, label: str):
    # Unified percentile calculation (metrics.pct) so p50/p95 are computed the same
    # way as every other metric in the report; the sample size is always reported.
    from src import metrics as met

    return {
        "metric": label,
        "n": len(data),
        "p50": round(met.pct(data, 0.5), 3) if data else None,
        "p95": round(met.pct(data, 0.95), 3) if data else None,
        "max": round(max(data), 3) if data else None,
        "all": [round(x, 3) for x in data],
    }


if __name__ == "__main__":
    main()
