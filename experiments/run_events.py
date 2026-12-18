import json
import os
import threading
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src import runner
from src.api_client import HarnessClient
from src.registry import JobRegistry, count_publications

ROOT = Path(__file__).resolve().parent.parent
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
    api = runner.start_api(env=env)


def _wait(c, jid, wanted, timeout=90):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        status = c.get_job(jid)["body"]
        if (
            status["state"] in wanted
            and status.get("run_id")
            and status.get("status_source") != "snapshot"
        ):
            return status
        time.sleep(0.1)
    raise TimeoutError(f"{jid} did not reach {wanted}")


def _observe_transition(client, job_id, state, timeout=15):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        result = client.get_job(job_id)["body"]
        if result["state"] != state:
            return result
        time.sleep(0.02)
    raise TimeoutError(f"{job_id} remained {state}")


def _server_latencies(deliveries: list[dict]) -> dict:
    """Match each dedicated latency job's receipt with its committed transition."""
    received = {
        event["job_id"]: datetime.fromisoformat(event["received_iso"]).timestamp()
        for event in deliveries
    }
    by_tenant = {"lat": [], "clat": []}
    target = {"lat": ("WAITING_EVENT", "RUNNING"), "clat": ("RUNNING", "CANCELLED")}
    for line in (DATA / "structured.log").read_text().splitlines():
        record = json.loads(line)
        tenant = record.get("tenant_id")
        if record["kind"] != "state_transition" or tenant not in target:
            continue
        if (record["state_before"], record["state_after"]) == target[tenant]:
            by_tenant[tenant].append(record["t"] - received[record["job_id"]])
    return {
        "approval_receipt_latency": _latency_block(
            by_tenant["lat"], "receipt_to_running"
        ),
        "cancel_receipt_latency": _latency_block(
            by_tenant["clat"], "receipt_to_cancelled"
        ),
    }


def _transition_metrics(rows):
    """Measure actual recorded state changes separately from invalid attempts."""
    allowed = {
        "QUEUED": {"RUNNING", "TIMED_OUT", "CANCELLED"},
        "RUNNING": {"WAITING_EVENT", "SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"},
        "WAITING_EVENT": {"RUNNING", "FAILED", "CANCELLED", "TIMED_OUT"},
    }
    transitions = defaultdict(list)
    for line in (DATA / "structured.log").read_text().splitlines():
        record = json.loads(line)
        if record["kind"] == "state_transition":
            transitions[record["job_id"]].append(record)
    invalid = mutations = 0
    for row in rows:
        state = "QUEUED"
        for change in transitions[row["job_id"]]:
            after = change["state_after"]
            if state != after:
                invalid += after not in allowed.get(state, set())
                mutations += state in _TERMINAL
            state = after
        if state != row["status"] or state not in _TERMINAL:
            raise RuntimeError(f"Incomplete transition log for {row['job_id']}")
    return invalid, mutations


def _race_publish(client, env):
    """Release a blocked publication and two HTTP requests from one barrier."""
    gate = DATA / "publish.gate"
    gate.touch()
    worker = runner.start_worker(
        env={**env, "SYNC_PAUSE_STEP": "publish", "SYNC_PAUSE_FILE": str(gate)}
    )
    try:
        job = client.create_job("e5", "e5")["body"]["job_id"]
        aid = _wait(client, job, {"WAITING_EVENT"})["pending_approval_id"]
        client.approve(job, aid)
        until = time.monotonic() + 30
        while not any(
            f"job={job}\tstep=publish" in line
            for line in (DATA / "correlated.log").read_text().splitlines()
        ):
            if time.monotonic() > until:
                raise TimeoutError("E5 did not enter publish")
            time.sleep(0.01)
        barrier = threading.Barrier(3, timeout=5)
        actions = {
            "approval": lambda: client.approve(job, aid),
            "cancel": lambda: client.cancel(job),
            "publish_release": gate.unlink,
        }

        def fire(name):
            barrier.wait()
            start = time.time()
            reply = actions[name]()
            return {
                "started_at": start,
                "outcome": reply["body"]["outcome"] if reply else "released",
            }

        with ThreadPoolExecutor(max_workers=3) as pool:
            outcomes = dict(zip(actions, pool.map(fire, actions)))
        final = client.wait_for_terminal(job)
        _completed_at(job)
        return {
            "state": final["state"],
            "publications": _pubs(job),
            "terminal_transitions": final["terminal_transitions"],
            "barrier": outcomes,
        }
    finally:
        gate.unlink(missing_ok=True)
        worker.stop()


def _pubs(job_id):
    return count_publications(DATA / "registry.db", job_id)


def _completed_at(job):
    registry = _db()
    try:
        until = time.monotonic() + 10
        while time.monotonic() < until:
            value = registry.get(job)["completed_iso"]
            if value:
                return datetime.fromisoformat(value).timestamp()
            time.sleep(0.02)
        raise TimeoutError(f"Missing terminal timestamp for {job}")
    finally:
        registry.close()


def _db():
    return JobRegistry(DATA / "registry.db")


def main():
    global DATA, RUN_SCHEDULER, RUN_TASK_QUEUE
    tag = uuid.uuid4().hex[:10]
    RUN_SCHEDULER = f"scheduler-events-{tag}"
    RUN_TASK_QUEUE = f"research-agent-events-{tag}"
    DATA = ROOT / "data" / f"events-{tag}"  # fresh, run-unique data dir
    runner.terminate_scheduler(RUN_SCHEDULER)
    DATA.mkdir(parents=True)
    env = {
        "HARNESS_DATA_DIR": str(DATA),
        "HARNESS_FORCE_MOCK": "1",
        "SEARCH_PROVIDER": "mock",
        "SCHEDULER_WORKFLOW_ID": RUN_SCHEDULER,
        "TEMPORAL_TASK_QUEUE": RUN_TASK_QUEUE,
    }
    try:
        _restart_api(env)
        c = HarnessClient()
        results = {"scenario": "literature_summary"}
        lat = []
        cancel_stop = []
        cancel_terminal = []

        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        j = c.create_job(tenant_id="e1", idempotency_key="e1", job_class="short")[
            "body"
        ]["job_id"]
        _wait(c, j, {"WAITING_EVENT"})
        aid = c.get_job(j)["body"]["pending_approval_id"]
        t = time.time()
        c.approve(j, aid)
        _observe_transition(c, j, "WAITING_EVENT", timeout=60)  # event -> transition
        transition_s = time.time() - t
        fin = c.wait_for_terminal(j, timeout=60)  # E1 must await the terminal state
        lat.append(transition_s)
        results["E1_approve_on_time"] = {
            "state": fin["state"],
            "transition_seconds": round(transition_s, 3),
            "publications": _pubs(j),
            "terminal": fin["state"],
        }

        j = c.create_job(
            tenant_id="e2", idempotency_key="e2", job_class="short", deadline_seconds=6
        )["body"]["job_id"]
        fin = c.wait_for_terminal(j, timeout=40)
        results["E2_no_approval_timeout"] = {
            "state": fin["state"],
            "error": fin["error"][:40],
            "publications": _pubs(j),
        }

        # E3: the SAME event_id delivered twice must be deduplicated: one logical
        # transition, one publication, and the delivery log must show both
        # deliveries (redelivery counted), while the dedup table has one row.
        j = c.create_job(tenant_id="e3", idempotency_key="e3", job_class="short")[
            "body"
        ]["job_id"]
        _wait(c, j, {"WAITING_EVENT"})
        aid = c.get_job(j)["body"]["pending_approval_id"]
        eid = "dup-approval"
        c.approve(j, aid, event_id=eid)
        r_dup = c.approve(j, aid, event_id=eid)  # duplicate delivery of same event_id
        c.approve(j, aid, event_id="second")  # a distinct approval event
        fin = c.wait_for_terminal(j, timeout=60)
        db = _db()
        deliveries = db.get_event_deliveries(j)
        dup_deliveries = [d for d in deliveries if d["event_id"] == eid]
        dedup_rows = [e for e in db.get_events(j) if e["event_id"] == eid]
        results["E3_duplicate_event"] = {
            "state": fin["state"],
            "publications": _pubs(j),  # must be 1
            # one logical transition
            "approvals_recorded": len(fin.get("approvals", [])),
            # API-level dedup intercepts the duplicate before the
            # workflow, so the workflow sees it once (dup_events=0) and the API
            # returns "deduplicated" (still counted as a redelivery in the log).
            "duplicate_api_outcome": r_dup["body"].get("outcome"),  # "deduplicated"
            "workflow_dup_events": fin.get("dup_events", 0),  # 0 (dedup at API)
            "dedup_table_rows_for_event": len(dedup_rows),  # must be 1
            # must be 2 (1 redelivery)
            "delivery_log_rows_for_event": len(dup_deliveries),
            "attempt_numbers": [d["attempt_no"] for d in dup_deliveries],  # [1, 2]
        }
        _completed_at(j)
        w.stop()

        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        j = c.create_job(
            tenant_id="e4",
            idempotency_key="e4",
            job_class="short",
            deadline_seconds=120,
        )["body"]["job_id"]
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
            "before": before,
            "after_approval": after,
            "publications": _pubs(j),
            "terminal_immutable": before == after == "CANCELLED",
            "late_event_outcome": outcomes,
        }
        _completed_at(j)
        w.stop()

        # E5 brings approval, cancellation and step completion together.
        _restart_api({**env, "PUBLISH_DELAY_MAX": "0.01"})
        results["E5_race"] = _race_publish(c, env)
        _restart_api(env)

        # E6: restart while waiting preserves state.
        runner.terminate_scheduler(RUN_SCHEDULER)
        w = runner.start_worker(env=env)
        j = c.create_job(
            tenant_id="e6",
            idempotency_key="e6",
            job_class="short",
            deadline_seconds=120,
        )["body"]["job_id"]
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
            "correlation_preserved": bool(aid) and aid == s1["pending_approval_id"],
            "final": fin["state"],
            "publications": _pubs(j),
        }
        _completed_at(j)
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
        _restart_api(
            {
                **env,
                "PUBLISH_DELAY_MAX": "15",
                "DELAY_SHORT_MAX": "0.05",
                "DELAY_LONG_MAX": "0.05",
            }
        )
        e7env = {
            **env,
            "PUBLISH_DELAY_MAX": "15",
            "DELAY_SHORT_MAX": "0.05",
            "DELAY_LONG_MAX": "0.05",
        }
        w = runner.start_worker(env=e7env)
        deadline_iso = (datetime.now(timezone.utc) + timedelta(seconds=12)).isoformat()
        j = c.create_job(
            tenant_id="e7",
            idempotency_key="e7",
            job_class="short",
            deadline_iso=deadline_iso,
        )["body"]["job_id"]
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
        assert pre_state not in _TERMINAL, (
            f"E7 precondition violated: race fired from terminal state {pre_state}"
        )
        # Wait until the deadline is RACE_DELTA away, then release the race barrier.
        RACE_DELTA = 2.0
        d_epoch = datetime.fromisoformat(deadline_iso).timestamp()
        while time.time() < d_epoch - RACE_DELTA:
            time.sleep(0.002)
        barrier = threading.Barrier(2, timeout=5)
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

        threads = [threading.Thread(target=f) for f in (approve_late, cancel)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        fin = c.wait_for_terminal(j, timeout=60)
        t_terminal = time.time()
        t_term = _completed_at(j)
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
        step_completed = (
            (pre_state == "RUNNING")
            and fin["state"] == "SUCCEEDED"
            and (t_term or t_terminal) > t_race
        )
        results["E7_race_with_barrier"] = {
            "final_state": fin["state"],
            "pre_race_state": pre_state,
            "pre_race_non_terminal": pre_state not in _TERMINAL,
            "valid_terminal": fin["state"] in ("SUCCEEDED", "CANCELLED", "TIMED_OUT"),
            "terminal_transitions": st_final["terminal_transitions"],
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
                "deadline_at": round(d_epoch - t_race, 3),
                "deadline_elapsed_at": round(deadline_epoch - t_race, 3),
                "terminal_transition_at": round((t_term or t_terminal) - t_race, 3),
            },
        }
        _completed_at(j)
        w.stop()
        _restart_api(env)  # restore the default durable config for the latency loops

        # E8 sends the first decision and cancellation near the actual deadline.
        _restart_api({**env, "DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.05"})
        e8env = {**env, "DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.05"}
        w = runner.start_worker(env=e8env)
        RACE_DELTA = 0.05
        deadline_iso = (
            datetime.now(timezone.utc) + timedelta(seconds=RACE_DELTA + 6)
        ).isoformat()
        j = c.create_job(
            tenant_id="e8",
            idempotency_key="e8",
            job_class="short",
            deadline_iso=deadline_iso,
        )["body"]["job_id"]
        _wait(c, j, {"WAITING_EVENT"}, timeout=30)
        aid = c.get_job(j)["body"]["pending_approval_id"]
        pre = c.get_job(j)["body"]
        pre_state = pre["state"]
        pre_awaiting = bool(pre.get("awaiting_approval", True))
        assert pre_state == "WAITING_EVENT", (
            f"E8 precondition: race must fire from WAITING_EVENT, got {pre_state}"
        )
        assert pre_awaiting, (
            "E8 precondition: job must be awaiting approval (no decision)"
        )
        # Wait until the deadline is RACE_DELTA away, then release the barrier.
        d_epoch = datetime.fromisoformat(deadline_iso).timestamp()
        while time.time() < d_epoch - RACE_DELTA:
            time.sleep(0.002)
        barrier = threading.Barrier(2, timeout=5)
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

        threads = [threading.Thread(target=f) for f in (approve_primary, cancel)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        fin = c.wait_for_terminal(j, timeout=60)
        t_terminal = time.time()
        t_term = _completed_at(j)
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
        concurrent = (ts.get("approve_at", t_race) < trans_at) and (
            ts.get("cancel_at", t_race) < trans_at
        )
        approve_out = next((o for k, o in outcomes if k == "approve"), None)
        cancel_out = next((o for k, o in outcomes if k == "cancel"), None)
        results["E8_literal_three_way_race"] = {
            "pre_race_state": pre_state,
            "pre_race_awaiting_no_decision": pre_awaiting,
            "final_state": fin["state"],
            "valid_terminal": fin["state"] in ("SUCCEEDED", "CANCELLED", "TIMED_OUT"),
            "exactly_one_terminal": fin["state"] in _TERMINAL
            and st_final.get("terminal_transitions", 1) == 1,
            "terminal_transitions": st_final["terminal_transitions"],
            "publications": pub_after,
            "publications_single_or_none": pub_after in (0, 1),
            "publications_match_state": pub_after
            == (1 if fin["state"] == "SUCCEEDED" else 0),
            "approve_outcome": approve_out,
            "cancel_outcome": cancel_out,
            "concurrent_requests": concurrent,
            "deadline_elapsed_during_race": deadline_elapsed,
            "state_after_late_mutation_attempts": final_state,
            "terminal_immutable": final_state == fin["state"],
            "timestamps_since_race": {
                "approve_at": round(ts.get("approve_at", 0) - t_race, 3),
                "cancel_at": round(ts.get("cancel_at", 0) - t_race, 3),
                "deadline_at": round(d_epoch - t_race, 3),
                "terminal_transition_at": round(trans_at - t_race, 3),
            },
        }
        _completed_at(j)
        w.stop()

        # Client-observed latencies. Never turn a failed poll into a sample.
        lat_n = int(os.environ.get("EVENT_LATENCY_SAMPLES", "30"))
        _restart_api({**env, "DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.4"})
        w = runner.start_worker(env=env)
        for i in range(lat_n):
            j = c.create_job("lat", f"lat{i}")["body"]["job_id"]
            aid = _wait(c, j, {"WAITING_EVENT"})["pending_approval_id"]
            start = time.monotonic()
            c.approve(j, aid, event_id=f"approve-lat-{i}")
            _observe_transition(c, j, "WAITING_EVENT")
            lat.append(time.monotonic() - start)
            _wait(c, j, {"SUCCEEDED"})

        for i in range(lat_n):
            j = c.create_job("clat", f"clat{i}", job_class="long")["body"]["job_id"]
            _wait(c, j, {"RUNNING"})
            start = time.monotonic()
            c.cancel(j)
            stopped = _observe_transition(c, j, "RUNNING")
            if stopped["state"] != "CANCELLED":
                raise RuntimeError(f"Unexpected cancel result: {stopped}")
            cancel_stop.append(time.monotonic() - start)
            _completed_at(j)
            cancel_terminal.append(time.monotonic() - start)
        _completed_at(j)
        w.stop()

        results["event_to_terminal_latency"] = _latency_block(
            lat, "event_to_transition"
        )
        results["cancel_to_stop_latency"] = _latency_block(
            cancel_stop, "cancel_to_stop"
        )
        results["cancel_to_terminal_latency"] = _latency_block(
            cancel_terminal, "cancel_to_terminal"
        )
        registry = _db()
        all_deliveries = registry.get_event_deliveries()
        results.update(_server_latencies(all_deliveries))
        results["redeliveries_total"] = registry.count_redeliveries()
        # Transactional outbox must be empty at the end: every delivery recorded in
        # SQLite was confirmed (no delivery left stuck at "delivering" by a crash).
        results["incomplete_deliveries"] = len(registry.pending_deliveries())
        registry.close()
        # Aggregate duplicate, late, invalid and terminal event metrics.
        # terminal events across the whole event experiment, from the delivery log.
        from src import metrics as met

        invalid, terminal_mutations = _transition_metrics(c.list_jobs())
        results["event_metrics"] = met.event_metrics(
            [{"outcome": d.get("outcome")} for d in all_deliveries],
            redeliveries=results["redeliveries_total"],
            terminal_mutations=terminal_mutations,
        )

        results["event_metrics"]["invalid_transitions"] = invalid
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
