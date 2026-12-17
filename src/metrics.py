import json
import time

from .config import DATA_DIR
from .models import REJECTED_STATE

LOG_FILE = DATA_DIR / "correlated.log"
STRUCTURED_LOG = DATA_DIR / "structured.log"


def correlate(job_id: str, step: str, attempt: int, event_id: str, detail: str) -> None:
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    line = f"{time.time():.3f}\tjob={job_id}\tstep={step}\tattempt={attempt}\tevent={event_id}\t{detail}\n"
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(line)


def structured_log(**fields) -> None:
    """Append one structured JSON-lines record. Fields typically include job_id,
    tenant_id, step, attempt, event_id, approval_id, state_before, state_after and
    run_id; unknown/none fields are kept so every record is self-describing."""
    rec = {"t": time.time()}
    rec.update({k: v for k, v in fields.items() if v is not None})
    STRUCTURED_LOG.parent.mkdir(parents=True, exist_ok=True)
    with open(STRUCTURED_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, default=str) + "\n")


def pct(data, p: float):
    if not data:
        return None
    s = sorted(data)
    k = (len(s) - 1) * p
    f = int(k)
    c = f + 1 if f + 1 < len(s) else f
    return s[f] + (s[c] - s[f]) * (k - f)


def _seconds(iso: str) -> float | None:
    if not iso:
        return None
    from datetime import datetime

    try:
        return datetime.fromisoformat(iso).timestamp()
    except Exception:
        return None


def compute_metrics(jobs: list[dict], work_by_user: dict | None = None) -> dict:
    by_key = {}  # (tenant, class) -> {"wait": [...], "done": [...]}
    all_wait, all_complete = [], []
    rejected, expired, succeeded, cancelled = 0, 0, 0, 0
    work_share = {}  # tenant -> completed count
    created_times, completed_times = [], []
    complete_counts = {"SUCCEEDED": 0, "FAILED": 0, "CANCELLED": 0, "TIMED_OUT": 0}

    for j in jobs:
        created = _seconds(j.get("created_iso"))
        started = _seconds(j.get("started_iso"))
        completed = _seconds(j.get("completed_iso"))
        key = (j.get("tenant_id"), j.get("job_class"))
        by_key.setdefault(key, {"wait": [], "complete": []})
        if created is not None and started is not None:
            w = started - created
            by_key[key]["wait"].append(w)
            all_wait.append(w)
        if completed is not None and created is not None:
            c = completed - created
            by_key[key]["complete"].append(c)
            all_complete.append(c)
            created_times.append(created)
            completed_times.append(completed)
        status = j.get("status")
        if status == REJECTED_STATE:
            rejected += 1
        if status in ("TIMED_OUT",):
            expired += 1
        if status == "SUCCEEDED":
            succeeded += 1
        if status == "CANCELLED":
            cancelled += 1
        if status in complete_counts:
            complete_counts[status] += 1
        if status in ("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"):
            work_share[j.get("tenant_id")] = work_share.get(j.get("tenant_id"), 0) + 1

    # Throughput over the real observation window: from the earliest job created
    # (experiment start) to the last completion.
    throughput = None
    if completed_times:
        window = max(completed_times) - min(created_times + completed_times)
        window = max(window, 1e-6)
        throughput = len(completed_times) / window

    def bucket(key):
        w = by_key.get(key, {"wait": [], "complete": []})
        return {
            "n_wait": len(w["wait"]),
            "wait_p50": pct(w["wait"], 0.5),
            "wait_p95": pct(w["wait"], 0.95),
            "wait_max": max(w["wait"]) if w["wait"] else None,
            "n_complete": len(w["complete"]),
            "complete_p50": pct(w["complete"], 0.5),
            "complete_p95": pct(w["complete"], 0.95),
            "complete_max": max(w["complete"]) if w["complete"] else None,
        }

    total_completed = sum(work_share.values()) or 1
    completed_share = {u: round(c / total_completed, 3) for u, c in work_share.items()}

    # processed_work_share_by_user: normalized actual activity execution time
    # (work units / total work), independent of how many jobs each tenant ran.
    processed_share = None
    if work_by_user:
        total_work = sum(v["work_seconds"] for v in work_by_user.values()) or 1.0
        processed_share = {
            u: round(v["work_seconds"] / total_work, 3)
            for u, v in sorted(work_by_user.items())
        }

    return {
        "overall": {
            "n": len(jobs),
            "wait_p50": pct(all_wait, 0.5),
            "wait_p95": pct(all_wait, 0.95),
            "max_wait": max(all_wait) if all_wait else None,
            "complete_p50": pct(all_complete, 0.5),
            "complete_p95": pct(all_complete, 0.95),
            "rejected": rejected,
            "expired": expired,
            "cancelled": cancelled,
            "succeeded": succeeded,
            "completed": sum(complete_counts.values()),
            "throughput_per_s": throughput,
        },
        "by_group": {f"{k[0]}:{k[1]}": bucket(k) for k in by_key},
        "completed_job_share_by_user": completed_share,
        "processed_work_share_by_user": processed_share,
    }


def summarize_attempts(step_attempts: dict) -> dict:
    """Given step -> list of physical activity attempt numbers, summarize repeated
    computations and duplicate side-effect attempts."""
    logical = {k for k, v in step_attempts.items() if v}
    total = sum(len(v) for v in step_attempts.values())
    extra_calls = sum(max(0, len(v) - 1) for v in step_attempts.values())
    repeated = {k: len(v) for k, v in step_attempts.items() if len(v) > 1}
    return {
        "physical_calls": total,
        "logical_steps": len(logical),
        "extra_calls": extra_calls,  # repeated LLM/tool calls due to retries/recovery
        # step -> attempt count (duplicate side-effect attempts)
        "repeated_steps": repeated,
    }


def event_metrics(
    events: list[dict], redeliveries: int = 0, terminal_mutations: int = 0
) -> dict:
    by_outcome = {}
    for e in events:
        o = e.get("outcome") or "unknown"
        by_outcome[o] = by_outcome.get(o, 0) + 1
    # Redeliveries and deduplicated events are separate metrics.
    deduplicated_events = by_outcome.get("deduplicated", 0)
    duplicate = deduplicated_events  # a duplicate event = one the workflow deduplicated
    late = by_outcome.get("late_approval", 0) + by_outcome.get(
        "ignored_decision_fixed", 0
    )
    invalid = by_outcome.get("invalid_state_queued", 0) + by_outcome.get(
        "not_delivered", 0
    )
    # Events after termination are counted but cannot mutate terminal state.
    terminal_events = by_outcome.get("ignored_terminal", 0)
    delivered = (
        by_outcome.get("delivered", 0)
        + by_outcome.get("approved", 0)
        + by_outcome.get("rejected", 0)
        + by_outcome.get("cancel_requested", 0)
        + by_outcome.get("cancelled", 0)
        + by_outcome.get("logged", 0)
    )
    return {
        "total": len(events),
        "by_outcome": by_outcome,
        "delivered": delivered,
        "duplicate": duplicate,
        "deduplicated_events": deduplicated_events,  # workflow-level dedup count
        "late": late,
        "invalid": invalid,
        "terminal_events": terminal_events,  # deliveries that arrived after terminal state
        "cancelled_while_queued": by_outcome.get("cancelled_while_queued", 0),
        "redeliveries": redeliveries,  # delivery-log redeliveries (attempt > 1)
        # Terminal-state changes beyond the single legitimate transition.
        "terminal_mutations": terminal_mutations,
    }
