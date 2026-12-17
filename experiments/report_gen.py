"""Generate the report tables and queue chart from the recorded observations."""

import csv
import json
import math
from pathlib import Path
from statistics import mean

REPORT = Path(__file__).resolve().parents[1] / "report" / "REPORT.md"
MEASUREMENTS = REPORT.parent / "measurements" / "literature_summary"
CHART = REPORT.parent / "queue.svg"
START = "<!-- AUTO-TABLES:START -->"
END = "<!-- AUTO-TABLES:END -->"
USERS = ("alice", "bob", "carol")
POLICIES = ("fifo", "fair")
SEEDS = (1, 2, 3)


def load_results(name: str) -> dict:
    return json.loads((MEASUREMENTS / f"{name}_results.json").read_text())


def _table(headers, rows) -> str:
    def line(values):
        return "| " + " | ".join(map(str, values)) + " |"

    return "\n".join([line(headers), line(["---"] * len(headers)), *map(line, rows)])


def failures_table() -> str:
    data = load_results("failures")
    labels = [
        ("Baseline", "baseline_no_failure"),
        ("Transient failure", "transient_retry_success"),
        ("Retry limit", "transient_exhausted"),
        ("Permanent error", "permanent"),
        ("Lost publication ACK", "lost_ack"),
        ("Restart during approval", "final"),
        ("Restart during planning", "final"),
        ("Step limit", "max_steps_exhausted"),
        ("Restart after planning", "final"),
        ("Changed worker settings", "config_snapshot_replay"),
    ]
    rows = []
    for i, (name, suffix) in enumerate(labels):
        job = data[f"S{i}_{suffix}"]
        attempts = job["attempts"]
        repeated = [
            f"{step} ×{len(seq)}" for step, seq in attempts.items() if len(seq) > 1
        ]
        rows.append(
            (
                f"S{i} {name}",
                job["state"],
                f"{job['completion_seconds']:.2f}",
                ", ".join(repeated) or "—",
                job["publications"],
            )
        )

    timing = []
    for key in (
        "S5_restart_between_steps",
        "S6_restart_during_call",
        "S8_recovery_between_steps",
    ):
        record = data[key]
        seconds = record["recovery"]
        timing.append(
            (
                key[:2],
                seconds["kill_to_ready_s"],
                seconds["ready_to_first_activity_s"],
                seconds["ready_to_waiting_s"],
                seconds["ready_to_complete_s"],
                record["recovery_summary"]["extra_calls"],
            )
        )
    return "\n\n".join(
        [
            "### Recovery and idempotency",
            _table(
                [
                    "Scenario",
                    "Outcome",
                    "Total s",
                    "Repeated step · attempts",
                    "Publications",
                ],
                rows,
            ),
            "Recovery times in seconds, measured from the "
            "restored worker’s readiness marker.",
            _table(
                [
                    "Run",
                    "Kill → ready",
                    "Ready → first step",
                    "Ready → waiting",
                    "Ready → terminal",
                    "Extra calls",
                ],
                timing,
            ),
        ]
    )


def events_table() -> str:
    data = load_results("events")
    rows = []
    for key, label, field in (
        ("E1_approve_on_time", "On-time approval", "terminal"),
        ("E2_no_approval_timeout", "No response", "state"),
        ("E3_duplicate_event", "Duplicate approval", "state"),
        ("E4_approval_after_cancel", "Approval after cancellation", "after_approval"),
        ("E5_race", "Approval and cancellation at publication", "state"),
        ("E6_restart_while_waiting", "Worker restart while waiting", "final"),
        ("E7_race_with_barrier", "Deadline during publication", "final_state"),
        (
            "E8_literal_three_way_race",
            "Decision and cancellation near deadline",
            "final_state",
        ),
    ):
        rows.append((f"{key[:2]} {label}", data[key][field], data[key]["publications"]))
    latency = []
    for key, label in (
        ("approval_receipt_latency", "Server · approval received → running"),
        ("cancel_receipt_latency", "Server · cancel received → stopped"),
        ("event_to_terminal_latency", "Client · approval → exit waiting"),
        ("cancel_to_stop_latency", "Client · cancel → stopped"),
        ("cancel_to_terminal_latency", "Client · cancel → persisted terminal status"),
    ):
        block = data[key]
        latency.append((label, block["n"], block["p50"], block["p95"], block["max"]))
    em = data["event_metrics"]
    return "\n\n".join(
        [
            "### External events",
            _table(["Scenario", "Outcome", "Publications"], rows),
            _table(["Observation", "n", "p50 s", "p95 s", "Max s"], latency),
            f"Of {em['total']} deliveries, {em['redeliveries']} repeated an event ID, "
            f"{em['late']} arrived too late for a decision and {em['terminal_events']} "
            "arrived after closure. The log shows "
            f"**{em['invalid_transitions']} invalid "
            f"transitions** and **{em['terminal_mutations']} terminal mutations**. "
            f"The outbox had {data['incomplete_deliveries']} pending deliveries.",
        ]
    )


def load_tables() -> str:
    data = load_results("load")
    header = ["Metric", "FIFO", "Round robin"]
    runs = {p: [data[f"{p}_seed{s}"] for s in SEEDS] for p in POLICIES}
    rows = []
    for label, key in [
        ("Completed jobs", "succeeded"),
        ("Wait p50, s", "wait_p50"),
        ("Wait p95, s", "wait_p95"),
        ("Longest wait, s", "max_wait"),
        ("Jobs per second", "throughput_per_s"),
        ("Largest queue", "max_queue_len"),
        ("Oldest queued job, s", "max_oldest_queued_age"),
        ("Peak steady queue", "steady_max_queue"),
        ("Peak burst queue", "burst_max_queue"),
        ("Drain after burst, s", "drain_s"),
    ]:
        row = [label]
        for policy in POLICIES:
            values = [{**r, **r["overall"], **r["phases"]}[key] for r in runs[policy]]
            row.append(f"{mean(values):.2f}")
        rows.append(row)
    for label, key in (("Rejections", "rejected"), ("Timeouts", "expired")):
        rows.append(
            [label, *(sum(r["overall"][key] for r in runs[p]) for p in POLICIES)]
        )
    rows.append(
        [
            "Cap violations",
            *(sum(len(r["concurrency_violations"]) for r in runs[p]) for p in POLICIES),
        ]
    )

    per_run = []
    for seed in SEEDS:
        for policy in POLICIES:
            run = data[f"{policy}_seed{seed}"]
            overall = run["overall"]
            share = run["processed_work_share_by_user"]
            per_run.append(
                (
                    seed,
                    policy,
                    overall["completed"],
                    f"{overall['wait_p95']:.2f}",
                    f"{overall['max_wait']:.2f}",
                    f"{overall['throughput_per_s']:.2f}",
                    *(f"{share[u]:.1%}" for u in USERS),
                )
            )
    groups = []
    for tenant in USERS:
        for cls in ("short", "long"):
            row = [tenant, cls]
            for p in POLICIES:
                group = [r["by_group"][f"{tenant}:{cls}"] for r in runs[p]]
                row.append(sum(g["n_wait"] for g in group))
                for key in ("wait_p50", "wait_p95", "wait_max"):
                    row.append(f"{mean(g[key] for g in group):.2f}")
            groups.append(row)
    return "\n\n".join(
        [
            "### Scheduling under a burst",
            "Each column averages three runs. Rejections, "
            "timeouts and violations are totals.",
            _table(header, rows),
            "![Number of queued jobs over time for both policies on seed 1](queue.svg)",
            "Per-run results. The last three columns show each "
            "tenant’s share of timed Activity work.",
            _table(
                ["Seed", "Policy", "n", "Wait p95 s", "Max s", "Jobs/s", *USERS],
                per_run,
            ),
            "Waiting time in seconds from creation to first execution. Counts sum the "
            "observations across seeds. Each time is the "
            "mean of three per-run statistics.",
            _table(
                [
                    "Tenant",
                    "Class",
                    "FIFO n",
                    "p50",
                    "p95",
                    "Max",
                    "Fair n",
                    "p50",
                    "p95",
                    "Max",
                ],
                groups,
            ),
        ]
    )


def overload_table() -> str:
    scenarios = [
        ("contention", "Single burst"),
        ("sustained", "Balanced flow"),
        ("sustained_fairness", "Imbalanced flow"),
    ]
    rows = []
    for key, name in scenarios:
        scenario = load_results(key)[key]
        for policy in POLICIES:
            run = scenario[policy]
            overall = run["overall"]
            share = (
                run["during_overload_work_share_by_user"]
                or run["processed_work_share_by_user"]
            )
            rows.append(
                (
                    name,
                    policy,
                    overall["succeeded"],
                    f"{overall['wait_p95']:.2f}",
                    run["max_queue_len"],
                    *[f"{share[u]:.1%}" for u in USERS],
                )
            )
    rejection = load_results("rejection")["rejection"]
    overall = rejection["overall"]
    return "\n\n".join(
        [
            "### Additional overload experiments",
            "The single burst uses whole-run work shares. "
            "Flow experiments use cumulative "
            "shares at the last sample with full capacity and a backlog.",
            _table(["Stream", "Policy", "n", "Wait p95 s", "Peak queue", *USERS], rows),
            "With the admission limit set to "
            f"{rejection['queue_limit']}, the API returned "
            f"**HTTP 429 for {rejection['rejected_api_429']} "
            f"of {overall['n']}** requests. "
            f"{overall['succeeded']} succeeded and {overall['expired']} expired.",
        ]
    )


def real_llm_table() -> str:
    rows = []
    questions = []
    tokens = 0
    calls = 0
    base = "measurements/literature_summary"
    for index, name in enumerate(("real_llm", "real_llm_recommendation"), start=1):
        data = load_results(name)
        llm = data["llm"]
        tokens += llm["total_tokens"]
        calls += llm["calls"]
        search = data["search"]
        relevant = sum(note["relevant"] for note in search["notes"])
        pdfs = sum(p["text_source"] == "arxiv_pdf" for p in search["assessments"])
        questions.append(
            f"{index}. [{data['request']}]({base}/{data['report_path']}) "
            f"— [per-call data]({base}/{name}_results.json) · `{data['model']}`"
        )
        rows.append(
            (
                index,
                data["state"],
                data["publications"],
                search["papers_reviewed"],
                pdfs,
                relevant,
                llm["calls"],
                f"{llm['prompt_tokens']:,}",
                f"{llm['completion_tokens']:,}",
                f"{llm['latency_seconds']:.2f}",
                f"{data['elapsed_seconds']:.2f}",
            )
        )
    return "\n\n".join(
        [
            "### Live arXiv and DeepSeek",
            "\n".join(questions),
            _table(
                [
                    "Run",
                    "State",
                    "Publications",
                    "Papers",
                    "PDFs",
                    "Relevant",
                    "Calls",
                    "Input tokens",
                    "Output tokens",
                    "Model s",
                    "Total s",
                ],
                rows,
            ),
            f"The two publications used **{tokens:,} tokens** across {calls} "
            "authenticated responses. PDFs count papers with extracted text. "
            "The model also sees the abstracts. "
            "Model time sums response latencies. Total "
            "time includes retrieval, workflow "
            "coordination, automated approval and observation of the terminal state.",
        ]
    )


def queue_chart() -> str:
    """Plot all sampled points for a matched pair on common axes."""
    runs = load_results("load")
    series = {}
    for p in POLICIES:
        with (MEASUREMENTS / runs[f"{p}_seed1"]["snapshot_file"]).open() as stream:
            series[p] = [
                (float(r["t"]), int(r["queued"])) for r in csv.DictReader(stream)
            ]
    max_t = math.ceil(max(t for points in series.values() for t, _ in points) / 20) * 20
    max_q = max(
        40, math.ceil(max(q for points in series.values() for _, q in points) / 40) * 40
    )

    def x(t):
        return 64 + 788 * t / max_t

    def y(q):
        return 282 - 208 * q / max_q

    phase = runs["fifo_seed1"]["phases"]
    start, end = x(phase["burst_start_s"]), x(phase["burst_end_s"])
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="900" '
        'height="340" viewBox="0 0 900 340">',
        "<title>Waiting for execution, seed 1</title>",
        '<rect width="900" height="340" rx="14" fill="#f7f9f6"/>',
        '<g font-family="Arial, sans-serif" fill="#203932" font-size="14">',
        '<text x="30" y="37" font-size="20" '
        'font-weight="bold">Queue length · seed 1</text>',
        f'<rect x="{start:.2f}" y="64" width="{end - start:.2f}" '
        'height="218" fill="#fae8c5"/>',
        f'<text x="{(start + end) / 2:.2f}" y="56" '
        'text-anchor="middle" fill="#86551c">Burst</text>',
    ]
    for q in range(0, max_q + 1, max_q // 4):
        svg.append(f'<path d="M64 {y(q)}H852" stroke="#d6e0da"/>')
        svg.append(f'<text x="51" y="{y(q) + 5}" text-anchor="end">{q}</text>')
    for t in range(0, max_t + 1, 20):
        svg.append(f'<text x="{x(t):.2f}" y="307" text-anchor="middle">{t}s</text>')
    for p, color, label, left in [
        ("fifo", "#147968", "FIFO", 612),
        ("fair", "#5a52be", "Round robin", 708),
    ]:
        points = " ".join(f"{x(t):.1f},{y(q):.1f}" for t, q in series[p])
        svg.append(
            f'<polyline points="{points}" stroke="{color}" '
            'stroke-width="2.5" fill="none"/>'
        )
        svg.append(f'<path d="M{left} 31h24" stroke="{color}" stroke-width="4"/>')
        svg.append(f'<text x="{left + 32}" y="36">{label}</text>')
    return "\n".join([*svg, "</g></svg>", ""])


def build() -> str:
    return "\n\n".join(
        [
            START,
            failures_table(),
            events_table(),
            load_tables(),
            overload_table(),
            real_llm_table(),
            END,
        ]
    )


def main() -> None:
    text = REPORT.read_text()
    before, _, remaining = text.partition(START)
    _, marker, after = remaining.partition(END)
    if not marker:
        raise SystemExit("REPORT.md is missing the generated table markers")
    section = build()
    CHART.write_text(queue_chart())
    REPORT.write_text(before + section + after)
    print("Regenerated report/REPORT.md and report/queue.svg")


if __name__ == "__main__":
    main()
