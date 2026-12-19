import json
import os
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src import metrics as met
from src.models import TERMINAL_STATES

from .scenarios import ActivityLog, ScenarioRun, save_results, simulation


def _observe_transition(client, job_id, state, timeout=15):
    until = time.monotonic() + timeout

    while time.monotonic() < until:
        result = client.get_job(job_id)["body"]

        if result["state"] != state:
            return result

        time.sleep(0.02)

    raise TimeoutError(f"{job_id} remained {state}")


def _server_latencies(data: Path, deliveries: list[dict]) -> dict:
    """Match each dedicated latency job's receipt with its committed transition."""

    received = {
        event["job_id"]: datetime.fromisoformat(event["received_iso"]).timestamp()
        for event in deliveries
    }
    transitions = {"lat": {}, "clat": {}}
    running = set()
    finished = {}

    for line in (data / "structured.log").read_text().splitlines():
        record = json.loads(line)

        tenant = record.get("tenant_id")

        if tenant not in transitions:
            continue

        job = record["job_id"]
        kind = record["kind"]

        if kind == "state_transition":
            before, after = record["state_before"], record["state_after"]

            # Dispatch can progress to waiting while the cancel signal is in flight.
            if (
                tenant == "lat" and (before, after) == ("WAITING_EVENT", "RUNNING")
            ) or (tenant == "clat" and after == "CANCELLED"):
                transitions[tenant][job] = record

        elif tenant == "clat" and kind in ("activity", "activity_finished"):
            attempt = (job, record["run_id"], record["activity_id"], record["attempt"])

            if kind == "activity":
                running.add(attempt)
            else:
                running.remove(attempt)
                finished[job] = record["t"]

    cancelled = transitions["clat"]
    unmatched = finished.keys() ^ cancelled.keys()

    if running or unmatched:
        raise RuntimeError(
            f"Incomplete activity trace for cancellations: {running=}, {unmatched=}"
        )

    samples = [
        {
            "job_id": job,
            "received_at": received[job],
            "last_activity_at": finished[job],
            "cancelled_at": record["t"],
            "state_before": record["state_before"],
        }
        for job, record in cancelled.items()
    ]
    resumed = [
        record["t"] - received[job] for job, record in transitions["lat"].items()
    ]
    stop = [max(0, row["last_activity_at"] - row["received_at"]) for row in samples]
    terminal = [row["cancelled_at"] - row["received_at"] for row in samples]

    return {
        "cancellation_samples": samples,
        "cancel_to_last_activity_latency": _latency_block(
            stop, "receipt_to_last_activity"
        ),
        "approval_receipt_latency": _latency_block(resumed, "receipt_to_running"),
        "cancel_receipt_latency": _latency_block(terminal, "receipt_to_cancelled"),
    }


def _transition_metrics(data: Path, rows):
    """Measure actual recorded state changes separately from invalid attempts."""

    allowed = {
        "QUEUED": {"RUNNING", "TIMED_OUT", "CANCELLED"},
        "RUNNING": {"WAITING_EVENT", "SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"},
        "WAITING_EVENT": {"RUNNING", "FAILED", "CANCELLED", "TIMED_OUT"},
    }
    transitions = defaultdict(list)

    for line in (data / "structured.log").read_text().splitlines():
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
                mutations += state in TERMINAL_STATES

            state = after

        if state != row["status"] or state not in TERMINAL_STATES:
            raise RuntimeError(f"Incomplete transition log for {row['job_id']}")

    return invalid, mutations


def _race_publish(run: ScenarioRun):
    """Release a blocked publication and two HTTP requests from one barrier."""

    client = run.client
    gate = run.data / "publish.gate"

    gate.touch()

    worker = run.start_worker(SYNC_PAUSE_STEP="publish", SYNC_PAUSE_FILE=str(gate))

    try:
        job = client.create_job("e5", "e5")["body"]["job_id"]

        aid = run.wait(job, "WAITING_EVENT")["pending_approval_id"]

        client.approve(job, aid)

        until = time.monotonic() + 30

        while not any(
            f"job={job}\tstep=publish" in line
            for line in (run.data / "correlated.log").read_text().splitlines()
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

        run.confirm_completion(job)

        return {
            "state": final["state"],
            "publications": run.publications(job),
            "terminal_transitions": final["terminal_transitions"],
            "barrier": outcomes,
        }

    finally:
        gate.unlink(missing_ok=True)
        worker.stop()


def _deadline_race(
    run: ScenarioRun,
    job: str,
    approval_id: str,
    deadline_iso: str,
    *,
    publishing: bool,
) -> dict:
    """Race approval and cancellation against a real deadline, then retry both."""

    client = run.client
    deadline = datetime.fromisoformat(deadline_iso).timestamp()
    lead = 2.0 if publishing else 0.05
    event_id = "race-approve" if publishing else "race-primary-approve"
    barrier = threading.Barrier(2, timeout=5)

    def send(action):
        barrier.wait()

        started = time.time()
        response = action()

        return started, response["body"]["outcome"]

    while time.time() < deadline - lead:
        time.sleep(0.002)

    start = time.time()

    with ThreadPoolExecutor(max_workers=2) as pool:
        approval = pool.submit(
            send, lambda: client.approve(job, approval_id, event_id=event_id)
        )
        cancellation = pool.submit(send, lambda: client.cancel(job))

        approve_at, approve_outcome = approval.result()
        cancel_at, cancel_outcome = cancellation.result()

    final = client.wait_for_terminal(job, timeout=60)
    completed = run.completed_at(job)

    run.confirm_completion(job)

    publications = run.publications(job)

    client.approve(job, approval_id, event_id=f"{job}-late")
    client.cancel(job)

    after = client.get_job(job)["body"]
    state = final["state"]
    times = {
        "approve_at": round(approve_at - start, 3),
        "cancel_at": round(cancel_at - start, 3),
        "deadline_at": round(deadline - start, 3),
        "terminal_transition_at": round(completed - start, 3),
    }

    result = {
        "final_state": state,
        "valid_terminal": state in ("SUCCEEDED", "CANCELLED", "TIMED_OUT"),
        "terminal_transitions": after["terminal_transitions"],
        "publications": publications,
        "publications_single_or_none": publications in (0, 1),
        "deadline_elapsed_during_race": start <= deadline <= completed,
        "state_after_late_mutation_attempts": after["state"],
        "terminal_immutable": after["state"] == state,
        "timestamps_since_race": times,
    }

    if publishing:
        result.update(
            deadline_iso=deadline_iso,
            steps_executed_at_terminal=final["steps_executed"],
            step_completion_during_race=state == "SUCCEEDED" and completed > start,
            api_outcomes=[("approve", approve_outcome), ("cancel", cancel_outcome)],
        )
    else:
        result.update(
            exactly_one_terminal=state in TERMINAL_STATES
            and after["terminal_transitions"] == 1,
            publications_match_state=publications == int(state == "SUCCEEDED"),
            approve_outcome=approve_outcome,
            cancel_outcome=cancel_outcome,
            concurrent_requests=max(approve_at, cancel_at) < completed,
        )

    return result


def _run(run: ScenarioRun) -> dict:
    c = run.client
    registry = run.registry
    results = {"scenario": "literature_summary"}
    lat = []
    cancel_stop = []
    cancel_terminal = []

    w = run.start_worker()

    j = c.create_job(tenant_id="e1", idempotency_key="e1", job_class="short")["body"][
        "job_id"
    ]

    aid = run.wait(j, "WAITING_EVENT")["pending_approval_id"]
    t = time.monotonic()

    c.approve(j, aid)
    _observe_transition(c, j, "WAITING_EVENT", timeout=60)

    transition_s = time.monotonic() - t
    fin = c.wait_for_terminal(j, timeout=60)

    lat.append(transition_s)
    results["E1_approve_on_time"] = {
        "state": fin["state"],
        "transition_seconds": round(transition_s, 3),
        "publications": run.publications(j),
        "terminal": fin["state"],
    }
    run.confirm_completion(j)

    j = c.create_job(
        tenant_id="e2", idempotency_key="e2", job_class="short", deadline_seconds=20
    )["body"]["job_id"]

    run.wait(j, "WAITING_EVENT", timeout=20)

    fin = c.wait_for_terminal(j, timeout=40)

    results["E2_no_approval_timeout"] = {
        "state": fin["state"],
        "error": fin["error"][:40],
        "publications": run.publications(j),
    }
    run.confirm_completion(j)

    # The API stores both deliveries but signals a confirmed event only once.
    j = c.create_job(tenant_id="e3", idempotency_key="e3", job_class="short")["body"][
        "job_id"
    ]

    aid = run.wait(j, "WAITING_EVENT")["pending_approval_id"]
    eid = "dup-approval"

    c.approve(j, aid, event_id=eid)

    r_dup = c.approve(j, aid, event_id=eid)

    c.approve(j, aid, event_id="second")

    fin = c.wait_for_terminal(j, timeout=60)
    deliveries = registry.get_event_deliveries(j)

    dup_deliveries = [d for d in deliveries if d["event_id"] == eid]
    dedup_rows = [e for e in registry.get_events(j) if e["event_id"] == eid]

    results["E3_duplicate_event"] = {
        "state": fin["state"],
        "publications": run.publications(j),
        "approvals_recorded": len(fin["approvals"]),
        "duplicate_api_outcome": r_dup["body"]["outcome"],
        "workflow_dup_events": fin["dup_events"],
        "dedup_table_rows_for_event": len(dedup_rows),
        "delivery_log_rows_for_event": len(dup_deliveries),
        "attempt_numbers": [d["attempt_no"] for d in dup_deliveries],
    }
    run.confirm_completion(j)
    w.stop()

    run.reset_scheduler()

    w = run.start_worker()
    j = c.create_job(
        tenant_id="e4",
        idempotency_key="e4",
        job_class="short",
        deadline_seconds=120,
    )["body"]["job_id"]

    aid = run.wait(j, "WAITING_EVENT")["pending_approval_id"]

    c.cancel(j)

    fin = c.wait_for_terminal(j, timeout=40)

    before = fin["state"]

    c.approve(j, aid)

    after = c.get_job(j)["body"]["state"]
    outcomes = [d["outcome"] for d in registry.get_event_deliveries(j)]

    results["E4_approval_after_cancel"] = {
        "before": before,
        "after_approval": after,
        "publications": run.publications(j),
        "terminal_immutable": before == after == "CANCELLED",
        "late_event_outcome": outcomes,
    }
    run.confirm_completion(j)
    w.stop()

    run.restart_api(PUBLISH_DELAY_MAX="0.01")
    results["E5_race"] = _race_publish(run)
    run.restart_api()

    w = run.start_worker()
    j = c.create_job(
        tenant_id="e6",
        idempotency_key="e6",
        job_class="short",
        deadline_seconds=120,
    )["body"]["job_id"]

    s1 = run.wait_for_approval_release(j)

    w.kill()

    w = run.start_worker()
    s2 = run.wait(j, "WAITING_EVENT", timeout=60)

    aid = s2["pending_approval_id"]

    c.approve(j, aid)

    fin = c.wait_for_terminal(j, timeout=60)

    results["E6_restart_while_waiting"] = {
        "state_after_restart": s2["state"],
        "deadline_preserved": s1["deadline_iso"] == s2["deadline_iso"],
        "correlation_preserved": bool(aid) and aid == s1["pending_approval_id"],
        "final": fin["state"],
        "publications": run.publications(j),
    }
    run.confirm_completion(j)
    w.stop()

    fast = {"DELAY_SHORT_MAX": "0.05", "DELAY_LONG_MAX": "0.05"}

    publish = {**fast, "PUBLISH_DELAY_MAX": "28"}

    run.restart_api(**publish)

    w = run.start_worker(**publish)
    deadline_iso = (datetime.now(timezone.utc) + timedelta(seconds=25)).isoformat()

    j = c.create_job("e7", "e7", deadline_iso=deadline_iso)["body"]["job_id"]

    aid = run.wait(j, "WAITING_EVENT", timeout=30)["pending_approval_id"]

    c.approve(j, aid)

    until = time.monotonic() + 20

    while time.monotonic() < until:
        pre = c.get_job(j)["body"]

        # A cached RUNNING status cannot prove publication started.
        if (
            pre["state"] == "RUNNING"
            and pre.get("steps_executed", 0) >= 7
            and f"job={j}\tstep=publish\t" in (run.data / "correlated.log").read_text()
        ):
            break

        time.sleep(0.1)
    else:
        raise TimeoutError("E7 did not reach publication")

    results["E7_race_with_barrier"] = {
        "pre_race_state": pre["state"],
        "pre_race_non_terminal": pre["state"] not in TERMINAL_STATES,
        "steps_before_race": pre["steps_executed"],
        **_deadline_race(run, j, aid, deadline_iso, publishing=True),
    }
    w.stop()

    # E8 sends the first decision just before the deadline.
    run.restart_api(**fast)

    w = run.start_worker(**fast)
    deadline_iso = (datetime.now(timezone.utc) + timedelta(seconds=20)).isoformat()

    j = c.create_job("e8", "e8", deadline_iso=deadline_iso)["body"]["job_id"]

    pre = run.wait(j, "WAITING_EVENT", timeout=30)

    if not pre["awaiting_approval"]:
        raise RuntimeError("E8 requires a pending approval")

    results["E8_literal_three_way_race"] = {
        "pre_race_state": pre["state"],
        "pre_race_awaiting_no_decision": pre["awaiting_approval"],
        **_deadline_race(
            run, j, pre["pending_approval_id"], deadline_iso, publishing=False
        ),
    }
    w.stop()

    lat_n = int(os.environ.get("EVENT_LATENCY_SAMPLES", "30"))

    run.restart_api(DELAY_SHORT_MAX="0.05", DELAY_LONG_MAX="0.4")

    w = run.start_worker()

    for i in range(lat_n):
        j = c.create_job("lat", f"lat{i}")["body"]["job_id"]

        aid = run.wait(j, "WAITING_EVENT")["pending_approval_id"]
        start = time.monotonic()

        c.approve(j, aid, event_id=f"approve-lat-{i}")
        _observe_transition(c, j, "WAITING_EVENT")
        lat.append(time.monotonic() - start)
        run.wait(j, "SUCCEEDED")

    activity_log = ActivityLog(run.data / "correlated.log")

    for i in range(lat_n):
        j = c.create_job("clat", f"clat{i}", job_class="long")["body"]["job_id"]

        run.wait(j, "RUNNING")
        activity_log.wait_for_step(j, after=0)

        start = time.monotonic()

        c.cancel(j)

        stopped = _observe_transition(c, j, "RUNNING")

        if stopped["state"] != "CANCELLED":
            raise RuntimeError(f"Unexpected cancel result: {stopped}")

        cancel_stop.append(time.monotonic() - start)
        run.completed_at(j)
        cancel_terminal.append(time.monotonic() - start)

    if lat_n:
        run.confirm_completion(j)

    w.stop()

    results["approval_to_resume_latency"] = _latency_block(lat, "event_to_transition")
    results["cancel_to_stop_latency"] = _latency_block(cancel_stop, "cancel_to_stop")
    results["cancel_to_terminal_latency"] = _latency_block(
        cancel_terminal, "cancel_to_terminal"
    )
    all_deliveries = registry.get_event_deliveries()

    results.update(_server_latencies(run.data, all_deliveries))

    if len(results["cancellation_samples"]) != lat_n:
        raise RuntimeError("Missing cancellation samples")

    results["redeliveries_total"] = registry.count_redeliveries()
    results["incomplete_deliveries"] = len(registry.pending_deliveries())
    invalid, terminal_mutations = _transition_metrics(run.data, c.list_jobs())

    results["event_metrics"] = met.event_metrics(
        all_deliveries,
        redeliveries=results["redeliveries_total"],
        terminal_mutations=terminal_mutations,
    )

    results["event_metrics"]["invalid_transitions"] = invalid

    return results


def main():
    with simulation("events") as run:
        results = _run(run)

    save_results("events", results)


def _latency_block(data, label: str):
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
