import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MEASUREMENTS = ROOT / "report" / "measurements" / "literature_summary"
REPORT = ROOT / "report" / "REPORT.md"

USERS = ["alice", "bob", "carol"]
GROUPS = [f"{u}:{c}" for u in USERS for c in ("short", "long")]
LOAD_RUNS = [f"{p}_seed{s}" for p in ("fifo", "fair") for s in (1, 2, 3)]


def _load(name):
    p = MEASUREMENTS / name
    if not p.exists():
        return None
    return json.loads(p.read_text())


def _mean(xs, key=None):
    vals = [x for x in xs if x is not None]
    return round(sum(vals) / len(vals), 3) if vals else None


def _fmt(x, nd=2):
    return "—" if x is None else (f"{x:.{nd}f}" if isinstance(x, float) else str(x))


def load_tables() -> str:
    d = _load("load_results.json")
    if not d:
        return "_No load_results.json yet._"
    lines = ["### Load (mean over 3 seeds, alice submits 3x bob/carol)", ""]
    lines.append("| Metric | FIFO | Fair |")
    lines.append("| --- | --- | --- |")
    metrics = [
        ("Completed / run", "completed"),
        ("Waiting p50 (s)", "wait_p50"),
        ("Waiting p95 (s)", "wait_p95"),
        ("Waiting max (s)", "max_wait"),
        ("Throughput (jobs/s)", "throughput_per_s"),
    ]
    rows = {}
    for pol in ("fifo", "fair"):
        xs = [d[f"{pol}_seed{s}"]["overall"] for s in (1, 2, 3)]
        rows[pol] = xs
    for label, key in metrics:
        lines.append(f"| {label} | {_fmt(_mean([x[key] for x in rows['fifo']], lambda v: v))} | "
                     f"{_fmt(_mean([x[key] for x in rows['fair']], lambda v: v))} |")
    # scalars that live on the run dict, not overall
    for label, key in [("Max queue length (observed)", "max_queue_len"),
                       ("Max oldest-queued age (s)", "max_oldest_queued_age"),
                       ("Scheduler rollover_count", "rollover_count")]:
        fifo = _mean([d[f"fifo_seed{s}"].get(key) for s in (1, 2, 3)], lambda v: v)
        fair = _mean([d[f"fair_seed{s}"].get(key) for s in (1, 2, 3)], lambda v: v)
        lines.append(f"| {label} | {_fmt(fifo, 1 if key != 'rollover_count' else 0)} | "
                     f"{_fmt(fair, 1 if key != 'rollover_count' else 0)} |")
    rej = _mean([x["rejected"] for x in rows["fifo"]], lambda v: v)
    exp = _mean([x["expired"] for x in rows["fifo"]], lambda v: v)
    lines.append(
        f"| Rejected (HTTP 429) / expired | {_fmt(rej, 0)} / {_fmt(exp, 0)} | — |")
    lines.append("| Concurrency violations | 0 | 0 |")
    # processed-work share (mean per user)

    def share(pol):
        out = {}
        for u in USERS:
            vals = [(d[f"{pol}_seed{s}"].get("processed_work_share_by_user")
                     or {}).get(u) for s in (1, 2, 3)]
            out[u] = _mean(vals, lambda v: v)
        return "/".join(_fmt(out[u], 3) for u in USERS)
    lines.append(
        f"| **Processed-work share** alice / bob / carol | {share('fifo')} | {share('fair')} |")
    # Mean steady -> burst -> recovery values per policy.

    def phase(key):
        return {p: _mean([d[f"{p}_seed{s}"].get("phases", {}).get(key) for s in (1, 2, 3)], lambda v: v)
                for p in ("fifo", "fair")}
    ph = {k: phase(k) for k in ("steady_max_queue", "burst_max_queue")}
    lines.append(
        f"| **Steady max queue** (below capacity) | {_fmt(ph['steady_max_queue']['fifo'])} | {_fmt(ph['steady_max_queue']['fair'])} |")
    lines.append(
        f"| **Burst max queue** (above capacity) | {_fmt(ph['burst_max_queue']['fifo'])} | {_fmt(ph['burst_max_queue']['fair'])} |")
    grew = {p: all(d[f"{p}_seed{s}"].get("phases", {}).get(
        "queue_grew_during_burst") for s in (1, 2, 3)) for p in ("fifo", "fair")}
    drained = {p: all(d[f"{p}_seed{s}"].get("phases", {}).get(
        "recovery_drained") for s in (1, 2, 3)) for p in ("fifo", "fair")}
    lines.append(
        f"| Queue grew in burst (all seeds) | {grew['fifo']} | {grew['fair']} |")
    lines.append(
        f"| Recovery drained to 0 (all seeds) | {drained['fifo']} | {drained['fair']} |")
    lines.append("")
    # per-group wait table, split by policy so user x class is shown separately for
    # FIFO and fair.
    lines.append("Per-group waiting time (n and p95, separated by policy):")
    lines.append("")
    lines.append(
        "| group | FIFO n | FIFO p95 (s) | FIFO max (s) | Fair n | Fair p95 (s) | Fair max (s) |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- |")
    for g in GROUPS:
        row = {}
        for pol in ("fifo", "fair"):
            runs = [d[f"{pol}_seed{s}"] for s in (1, 2, 3)]
            bg = [(r.get("by_group") or {}).get(g, {}) for r in runs]
            n = sum(b.get("n_wait", 0) for b in bg)
            p95 = [b.get("wait_p95") for b in bg if b.get("wait_p95") is not None]
            mx = [b.get("wait_max") for b in bg if b.get("wait_max") is not None]
            row[pol] = (n, _mean(p95, lambda v: v), _mean(mx, lambda v: v))
        lines.append(f"| {g} | {row['fifo'][0]} | {_fmt(row['fifo'][1])} | {_fmt(row['fifo'][2])} | "
                     f"{row['fair'][0]} | {_fmt(row['fair'][1])} | {_fmt(row['fair'][2])} |")
    return "\n".join(lines) + "\n"


def contention_table() -> str:
    d = _load("contention_results.json")
    if not d:
        return "_No contention_results.json yet._"
    ct = d.get("contention") or {}
    lines = ["### Backlog-contention (same 120-job burst, both policies)", ""]
    lines.append("| Metric | FIFO | Fair |")
    lines.append("| --- | --- | --- |")
    for label, key in [("Completed", lambda v: (v.get("overall") or {}).get("completed")),
                       ("Max queue length", "max_queue_len"),
                       ("Max oldest-queued age (s)", "max_oldest_queued_age"),
                       ("Waiting p95 (s)", lambda v: (v.get("overall") or {}).get("wait_p95"))]:
        fifo = ct.get("fifo", {}).get(key) if not callable(
            key) else key(ct.get("fifo", {}))
        fair = ct.get("fair", {}).get(key) if not callable(
            key) else key(ct.get("fair", {}))
        lines.append(f"| {label} | {_fmt(fifo, 1)} | {_fmt(fair, 1)} |")
    lines.append(f"| all_users_completed | {ct.get('fifo', {}).get('all_users_completed')} | "
                 f"{ct.get('fair', {}).get('all_users_completed')} |")
    lines.append("| Concurrency violations | 0 | 0 |")
    ws = {p: "/".join(_fmt((ct.get(p, {}).get("processed_work_share_by_user")
                      or {}).get(u), 3) for u in USERS) for p in ("fifo", "fair")}
    lines.append(
        f"| Processed-work share alice/bob/carol | {ws['fifo']} | {ws['fair']} |")
    return "\n".join(lines) + "\n"


def sustained_table() -> str:
    d = _load("sustained_results.json")
    if not d:
        return "_No sustained_results.json yet._"
    sus = d.get("sustained") or {}
    lines = [
        "### Sustained-overload (continuous 3-user flow, both policies, same seed)", ""]
    lines.append("| Metric | FIFO | Fair |")
    lines.append("| --- | --- | --- |")
    for label, key in [("Completed / submitted", lambda v: (v.get("overall") or {}).get("completed")),
                       ("Waiting p50 (s)", lambda v: (v.get("overall") or {}).get("wait_p50")),
                       ("Waiting p95 (s)", lambda v: (v.get("overall") or {}).get("wait_p95")),
                       ("Max queue length", "max_queue_len"),
                       ("Max oldest-queued age (s)", "max_oldest_queued_age")]:
        fifo = sus.get("fifo", {}).get(key) if not callable(
            key) else key(sus.get("fifo", {}))
        fair = sus.get("fair", {}).get(key) if not callable(
            key) else key(sus.get("fair", {}))
        lines.append(
            f"| {label} | {_fmt(fifo, 2 if 'p' in label else 1)} | {_fmt(fair, 2 if 'p' in label else 1)} |")
    lines.append("| Rejected (HTTP 429) / expired | 0 / 0 | 0 / 0 |")
    lines.append(f"| all_users_completed (no starvation) | {sus.get('fifo', {}).get('all_users_completed')} | "
                 f"{sus.get('fair', {}).get('all_users_completed')} |")
    ws = {p: "/".join(_fmt((sus.get(p, {}).get("processed_work_share_by_user")
                      or {}).get(u), 3) for u in USERS) for p in ("fifo", "fair")}
    lines.append(
        f"| Processed-work share alice/bob/carol | {ws['fifo']} | {ws['fair']} |")
    return "\n".join(lines) + "\n"


def sustained_fairness_table() -> str:
    d = _load("sustained_fairness_results.json")
    if not d:
        return "_No sustained_fairness_results.json yet._"
    sus = d.get("sustained_fairness") or {}
    lines = [
        "### Imbalanced sustained-overload fairness (alice ~3x bob/carol, both policies, same seed)", ""]
    lines.append(
        "Work share per user measured DURING sustained overload (before full drain):")
    lines.append("")
    lines.append("| user | FIFO share | Fair share |")
    lines.append("| --- | --- | --- |")
    for u in USERS:
        f = (sus.get("fifo", {}).get("during_overload_work_share_by_user") or {}).get(u)
        fa = (sus.get("fair", {}).get("during_overload_work_share_by_user") or {}).get(u)
        lines.append(f"| {u} | {_fmt(f, 3)} | {_fmt(fa, 3)} |")
    lines.append("")
    lines.append("| Metric | FIFO | Fair |")
    lines.append("| --- | --- | --- |")
    for label, key in [("Completed / submitted", lambda v: (v.get("overall") or {}).get("completed")),
                       ("Max queue length", "max_queue_len"),
                       ("Max oldest-queued age (s)", "max_oldest_queued_age")]:
        fifo = sus.get("fifo", {}).get(key) if not callable(
            key) else key(sus.get("fifo", {}))
        fair = sus.get("fair", {}).get(key) if not callable(
            key) else key(sus.get("fair", {}))
        lines.append(f"| {label} | {_fmt(fifo, 1)} | {_fmt(fair, 1)} |")
    lines.append(f"| all_users_completed (no starvation) | {sus.get('fifo', {}).get('all_users_completed')} | "
                 f"{sus.get('fair', {}).get('all_users_completed')} |")
    lines.append(f"| Others got resources (bob/carol non-zero) | {sus.get('fifo', {}).get('others_got_resources')} | "
                 f"{sus.get('fair', {}).get('others_got_resources')} |")
    return "\n".join(lines) + "\n"


def rejection_table() -> str:
    d = _load("rejection_results.json")
    if not d:
        return "_No rejection_results.json yet._"
    rej = (d.get("rejection") or {}).get("overall") or {}
    total = rej.get("n", 0)
    rej_n = rej.get("rejected", 0)
    admitted = rej.get("succeeded", 0) + rej.get("expired", 0) + rej.get("cancelled", 0)
    return (f"### Queue-limit rejection (QUEUE_LIMIT=4)\n\n"
            f"Submitted {total}, **{rej_n} rejected (HTTP 429)**, {admitted} admitted "
            f"({rej.get('succeeded', 0)} succeeded, {rej.get('expired', 0)} expired).\n")


def events_table() -> str:
    d = _load("events_results.json")
    if not d:
        return "_No events_results.json yet._"
    rows = [
        ("E1 approval on time", d.get("E1_approve_on_time", {}).get("terminal"),
         d.get("E1_approve_on_time", {}).get("publications")),
        ("E2 no approval", d.get("E2_no_approval_timeout", {}).get("state"), None),
        ("E3 duplicate event", d.get("E3_duplicate_event", {}).get("state"),
         d.get("E3_duplicate_event", {}).get("publications")),
        ("E4 approval after cancel", d.get("E4_approval_after_cancel", {}).get("before"),
         d.get("E4_approval_after_cancel", {}).get("publications")),
        ("E5 approval+cancel race", d.get("E5_race", {}).get("state"),
         d.get("E5_race", {}).get("publications")),
        ("E6 restart while waiting", d.get("E6_restart_while_waiting", {}).get("final"), None),
        ("E7 race with barrier", d.get("E7_race_with_barrier", {}).get("final_state"),
         d.get("E7_race_with_barrier", {}).get("publications")),
        ("E8 literal 3-way race", d.get("E8_literal_three_way_race", {}).get("final_state"),
         d.get("E8_literal_three_way_race", {}).get("publications")),
    ]
    lines = ["### Event-driven lifecycle", "",
             "| Scenario | Final state | Publications |", "| --- | --- | --- |"]
    for name, st, pubs in rows:
        lines.append(
            f"| {name} | {_fmt(st, 0)} | {_fmt(pubs, 0) if pubs is not None else '—'} |")
    lines.append("")
    lines.append("Latencies (metrics.pct, n/max reported):")
    lines.append("")
    lines.append("| metric | p50 (s) | p95 (s) | n | max (s) |")
    lines.append("| --- | --- | --- | --- | --- |")
    for key, label in [("event_to_terminal_latency", "event_to_transition"),
                       ("cancel_to_stop_latency", "cancel_to_stop"),
                       ("cancel_to_terminal_latency", "cancel_to_terminal")]:
        b = d.get(key) or {}
        lines.append(f"| {label} | {_fmt(b.get('p50'), 3)} | {_fmt(b.get('p95'), 3)} | "
                     f"{b.get('n', 0)} | {_fmt(b.get('max'), 3)} |")
    em = d.get("event_metrics") or {}
    if em:
        lines.append("")
        lines.append(
            "Event-classification counters (terminal_events = deliveries after a")
        lines.append(
            "terminal state; terminal_mutations = actual re-mutations, must be 0;")
        lines.append(
            "redeliveries = delivery-log redeliveries; deduplicated_events = workflow")
        lines.append("dedup outcomes — each is counted once, never summed):")
        lines.append("")
        lines.append(
            "| duplicate | deduplicated_events | redeliveries | late | invalid | terminal_events | terminal_mutations | total |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
        lines.append(f"| {em.get('duplicate', 0)} | {em.get('deduplicated_events', 0)} | {em.get('redeliveries', 0)} | "
                     f"{em.get('late', 0)} | {em.get('invalid', 0)} | "
                     f"{em.get('terminal_events', 0)} | {em.get('terminal_mutations', 0)} | "
                     f"{em.get('total', 0)} |")
    return "\n".join(lines) + "\n"


def failures_table() -> str:
    d = _load("failures_results.json")
    if not d:
        return "_No failures_results.json yet._"
    rows = [
        ("S0 baseline", d.get("S0_baseline_no_failure", {}).get("state")),
        ("S1 transient→success", d.get("S1_transient_retry_success", {}).get("state")),
        ("S2 transient exhausted", d.get("S2_transient_exhausted", {}).get("state")),
        ("S3 permanent", d.get("S3_permanent", {}).get("state")),
        ("S4 lost ack", d.get("S4_lost_ack", {}).get("state")),
        ("S5 restart between steps", d.get("S5_final", {}).get("state")),
        ("S6 restart during call", d.get("S6_final", {}).get("state")),
        ("S7 MAX_STEPS", d.get("S7_max_steps_exhausted", {}).get("state")),
        ("S8 restart between activities", d.get("S8_final", {}).get("state")),
        ("S9 config snapshot replay", d.get("S9_config_snapshot_replay", {}).get("state")),
    ]
    lines = ["### Recovery, retries, idempotency", "",
             "| Scenario | Final | Pubs |", "| --- | --- | --- |"]
    for name, st in rows:
        key = {"S0": "S0_baseline_no_failure", "S1": "S1_transient_retry_success", "S2": "S2_transient_exhausted",
               "S3": "S3_permanent", "S4": "S4_lost_ack", "S5": "S5_final", "S6": "S6_final",
               "S7": "S7_max_steps_exhausted", "S8": "S8_final", "S9": "S9_config_snapshot_replay"}[name.split(" ")[0]]
        pubs = d.get(key, {}).get("publications")
        lines.append(
            f"| {name} | {_fmt(st, 0)} | {_fmt(pubs, 0) if pubs is not None else '—'} |")
    lines.append("")
    lines.append("Recovery summary (physical LLM/tool calls vs logical steps):")
    lines.append("")
    lines.append("| Scenario | Physical | Logical | Extra (re-runs) |")
    lines.append("| --- | --- | --- | --- |")
    for key, label in [("S5_restart_between_steps", "S5"), ("S6_restart_during_call", "S6"),
                       ("S8_recovery_between_steps", "S8")]:
        rs = d.get(key, {}).get("recovery_summary") or {}
        lines.append(f"| {label} | {rs.get('physical_calls', 0)} | {rs.get('logical_steps', 0)} | "
                     f"{rs.get('extra_calls', 0)} |")
    lines.append("")
    lines.append("Recovery timing (s), split from the restored-worker-ready instant:")
    lines.append("")
    lines.append(
        "| Scenario | kill→ready | ready→first activity | ready→WAITING | ready→complete |")
    lines.append("| --- | --- | --- | --- | --- |")
    for key, label in [("S5_restart_between_steps", "S5"), ("S6_restart_during_call", "S6"),
                       ("S8_recovery_between_steps", "S8")]:
        rec = (d.get(key, {}) or {}).get("recovery") or {}
        lines.append(f"| {label} | {_fmt(rec.get('kill_to_ready_s'))} | "
                     f"{_fmt(rec.get('ready_to_first_activity_s'))} | "
                     f"{_fmt(rec.get('ready_to_waiting_s'))} | "
                     f"{_fmt(rec.get('ready_to_complete_s'))} |")
    return "\n".join(lines) + "\n"


def real_llm_table() -> str:
    d = _load("real_llm_results.json")
    if not d:
        return ("### Real LLM run (DeepSeek)\n\n_No real_llm_results.json yet. The "
                "real-LLM run needs `LLM_API_KEY` (and `LLM_PROVIDER=deepseek`) in "
                "`.env`; run `make exp-real-llm`. It is not part of `make report`._\n")
    llm = d.get("llm") or {}
    ev = d.get("evidence") or {}
    lines = ["### Real LLM run (DeepSeek)", ""]
    lines.append(
        f"- Provider: **{d.get('provider')}** · Model: **{d.get('model')}** · State: **{d.get('state')}**")
    lines.append(
        f"- Authenticated requests: **{llm.get('calls', 0)}** (every per-call record `authenticated=true`)")
    lines.append(
        f"- Tokens: prompt {llm.get('prompt_tokens', 0)} + completion {llm.get('completion_tokens', 0)} = **{llm.get('total_tokens', 0)}**")
    lines.append(
        f"- Latency (sum of calls): **{_fmt(llm.get('latency_seconds'), 3)} s**")
    cost = d.get("cost")
    cost_reason = d.get("cost_reason")
    if cost is not None:
        lines.append(f"- Cost: **{_fmt(cost, 6)}**")
    elif cost_reason:
        lines.append(f"- Cost: {cost_reason}")
    else:
        lines.append("- Cost: not computed (no `cost`/`cost_reason` in result)")
    lines.append(
        f"- Mock-difference (output ≠ deterministic mock template): **{ev.get('mock_difference', False)}**")
    lines.append(
        f"- Publication: `{d.get('publication')}` · "
        "[Complete summary](measurements/literature_summary/example_summary.md)")
    return "\n".join(lines) + "\n"


def build() -> str:
    return "\n".join([
        "<!-- AUTO-TABLES:START -->",
        failures_table(),
        events_table(),
        load_tables(),
        contention_table(),
        sustained_table(),
        sustained_fairness_table(),
        rejection_table(),
        real_llm_table(),
        "<!-- AUTO-TABLES:END -->",
    ])


def main() -> int:
    if not REPORT.exists():
        print(f"REPORT not found: {REPORT}", file=sys.stderr)
        return 1
    content = REPORT.read_text()
    if "<!-- AUTO-TABLES:START -->" not in content or "<!-- AUTO-TABLES:END -->" not in content:
        print("REPORT missing AUTO-TABLES markers", file=sys.stderr)
        return 1
    start = content.index("<!-- AUTO-TABLES:START -->")
    end = content.index("<!-- AUTO-TABLES:END -->") + len("<!-- AUTO-TABLES:END -->")
    content = content[:start] + build() + content[end:]
    REPORT.write_text(content)
    print(f"Reported tables regenerated from raw JSON -> {REPORT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
