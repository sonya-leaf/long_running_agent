import csv
import json
import math
from datetime import datetime, timezone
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
    path = MEASUREMENTS / f"{name}_results.json"

    return json.loads(path.read_text(encoding="utf-8"))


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
            f"{step} ×{len(seq)}"
            for step, seq in attempts.items()
            if any(attempt > 1 for attempt in seq)
        ]

        rows.append(
            (
                f"S{i} {name}",
                job["state"],
                f"{job['completion_seconds']:.2f}",
                sum(len(seq) for seq in attempts.values()),
                len(job["finished_steps"]),
                ", ".join(repeated) or "—",
                job["publications"],
            )
        )

    controls = load_results("controls")

    controls["S5"] = data["S0_baseline_no_failure"]

    comparison = []
    timing = []

    for key in (
        "S5_restart_between_steps",
        "S6_restart_during_call",
        "S8_recovery_between_steps",
    ):
        case = key[:2]
        baseline = controls[case]["completion_seconds"]
        interrupted = data[f"{case}_final"]["completion_seconds"]
        record = data[key]
        seconds = record["recovery"]

        comparison.append(
            (
                case,
                f"{baseline:.3f}",
                f"{interrupted:.3f}",
                f"{interrupted - baseline:+.3f}",
            )
        )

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
                    "Started",
                    "Finished",
                    "Retried step · attempts",
                    "Publications",
                ],
                rows,
            ),
            "Started counts physical attempts recorded before the call. Finished "
            "includes successful and failed returns. A worker kill can leave an "
            "attempt without a duration. S5 compared the SHA-256 digests of the "
            "draft before shutdown, the copy read during the outage and the "
            "published report. All three matched.",
            "S5, S6 and S8 have controls with matching delays. S5 "
            "uses S0. The [additional controls](measurements/literature_summary/"
            "controls_results.json) retain the long steps in S6 and the "
            "five-second pause in S8. Each comparison uses one job per condition.",
            _table(
                ["Run", "Uninterrupted s", "Restarted s", "Difference s"], comparison
            ),
            "Recovery times in seconds. The S5 kill-to-ready interval includes "
            "the offline read. Only a live query counts as recovery.",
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
        (
            "cancel_to_last_activity_latency",
            "Worker · cancel received → last step finished",
        ),
        ("cancel_receipt_latency", "Server · cancel received → CANCELLED"),
        ("approval_to_resume_latency", "Client · approval → exit waiting"),
        ("cancel_to_stop_latency", "Client · cancel → observed CANCELLED"),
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


def policy_effect(runs: dict) -> str:
    """Keep the interpretation consistent when a measurement is replaced."""

    def difference(metric):
        fifo, fair = (mean(map(metric, runs[p])) for p in POLICIES)

        return (fair / fifo - 1) * 100

    def tail(run, users):
        return mean(
            group["wait_p95"]
            for key, group in run["by_group"].items()
            if key.split(":")[0] in users
        )

    smaller = difference(lambda r: tail(r, ("bob", "carol")))
    largest = difference(lambda r: tail(r, ("alice",)))
    throughput = difference(lambda r: r["overall"]["throughput_per_s"])
    aggregate = difference(lambda r: r["overall"]["wait_p95"])

    return (
        "Compared with FIFO, round robin changed the mean of the per-class "
        f"p95 waits by **{smaller:+.1f}% for Bob and Carol** and "
        f"**{largest:+.1f}% for Alice**. Each class and seed has equal weight "
        "in these comparisons. Across all jobs, the mean run-level p95 changed "
        f"by {aggregate:+.1f}% and throughput by {throughput:+.1f}%."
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
        ["HTTP retries", *(sum(r["http_retries"] for r in runs[p]) for p in POLICIES)]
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
                    f"{1000 * run['offer_delay_p95']:.1f}",
                    f"{run['admission_latency_p95']:.2f}",
                    f"{overall['wait_p50']:.2f}",
                    f"{overall['wait_p95']:.2f}",
                    f"{overall['max_wait']:.2f}",
                    f"{run['max_oldest_queued_age']:.2f}",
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

    slowest = max(data.values(), key=lambda run: run["offer_delay_p95"])

    policy_name = {"fair": "round robin", "fifo": "FIFO"}[slowest["policy"]]

    return "\n\n".join(
        [
            "### Scheduling under a burst",
            "Each policy column averages three runs of 200 jobs. Rejections, "
            "timeouts, HTTP retries and violations are totals.",
            _table(header, rows),
            policy_effect(runs),
            "![Queue length and running slots over time for seed 1](queue.svg)",
            "The shaded band marks the planned burst. The top panel uses every "
            "sample. The lower panel averages slot counts in two-second windows "
            "and marks the final empty sample for each policy. Dashed segments "
            "bridge observations more than four seconds apart. No samples "
            "were imputed.",
            "Offer lag measures how late the driver started each request "
            "relative to its scheduled time. POST latency runs from the first "
            "request to the admission response, including retries. "
            "The last three columns show each "
            "tenant’s share of timed Activity work.",
            _table(
                [
                    "Seed",
                    "Policy",
                    "n",
                    "Offer lag p95 ms",
                    "POST p95 s",
                    "Wait p50 s",
                    "Wait p95 s",
                    "Max s",
                    "Oldest s",
                    "Jobs/s",
                    *USERS,
                ],
                per_run,
            ),
            f"The largest p95 offer lag was {slowest['offer_delay_p95']:.3f} s "
            f"for {policy_name} on seed {slowest['seed']}. "
            "Paired runs share the same scheduled stream. Differences in actual "
            "dispatch and admission times also contribute to the observed waits.",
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
                    run["http_retries"],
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
            _table(
                [
                    "Stream",
                    "Policy",
                    "n",
                    "Wait p95 s",
                    "Peak queue",
                    "HTTP retries",
                    *USERS,
                ],
                rows,
            ),
            "The driver reuses the original creation key if HTTP 500 or 503 "
            "requires a retry. Each accepted job has exactly one publication "
            "in the registry.",
            "With the admission limit set to "
            f"{rejection['queue_limit']}, the API returned "
            f"**HTTP 429 for {rejection['rejected_api_429']} "
            f"of {overall['n']}** requests. "
            f"{overall['succeeded']} succeeded and {overall['expired']} expired.",
        ]
    )


def real_llm_table() -> str:
    data = load_results("real_llm")

    llm = data["llm"]
    search = data["search"]
    base = "measurements/literature_summary"
    created = datetime.fromisoformat(data["created_iso"]).astimezone(timezone.utc)

    relevant = sum(note["relevant"] for note in search["notes"])
    pdfs = sum(p["text_source"] == "arxiv_pdf" for p in search["assessments"])

    return "\n\n".join(
        [
            "### Live arXiv and DeepSeek",
            f"[{data['request']}]({base}/{data['report_path']}) "
            f"· [Per-call data]({base}/real_llm_results.json)",
            f"{created:%Y-%m-%d %H:%M:%S UTC} · `{data['model']}` · "
            f"**{data['state']}** · {data['publications']} publication",
            _table(
                [
                    "Papers",
                    "PDFs",
                    "Relevant",
                    "Calls",
                    "Input tokens",
                    "Output tokens",
                    "Total tokens",
                    "Model s",
                    "Total s",
                ],
                [
                    (
                        search["papers_reviewed"],
                        pdfs,
                        relevant,
                        llm["calls"],
                        f"{llm['prompt_tokens']:,}",
                        f"{llm['completion_tokens']:,}",
                        f"{llm['total_tokens']:,}",
                        f"{llm['latency_seconds']:.2f}",
                        f"{data['elapsed_seconds']:.2f}",
                    )
                ],
            ),
            "PDFs count papers with extracted text. The model also sees the abstracts. "
            "Model time sums response latencies. Total time includes retrieval, "
            "workflow coordination, approval and the final status check.",
        ]
    )


def queue_chart() -> str:
    """Compare the backlog and slot occupancy on one time axis."""

    runs = load_results("load")
    series = {}

    for policy in POLICIES:
        run = runs[f"{policy}_seed1"]

        with (MEASUREMENTS / run["snapshot_file"]).open(encoding="utf-8") as stream:
            series[policy] = [
                (float(r["t"]), int(r["queued"]), int(r["running"]))
                for r in csv.DictReader(stream)
            ]

    all_points = [point for samples in series.values() for point in samples]

    max_t = math.ceil(max(t for t, _, _ in all_points) / 20) * 20
    max_q = max(40, math.ceil(max(q for _, q, _ in all_points) / 40) * 40)
    slots = runs["fifo_seed1"]["max_concurrency"]

    def x(t):
        return 64 + 788 * t / max_t

    phase = runs["fifo_seed1"]["phases"]

    start, end = x(phase["burst_start_s"]), x(phase["burst_end_s"])

    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="900" '
        'height="536" viewBox="0 0 900 536" role="img">',
        "<title>Queue and running slots for two policies on seed 1</title>",
        "<desc>The shaded interval marks the planned burst. "
        "Slot counts are sample means in two-second windows. "
        "Dashes mark gaps over four seconds.</desc>",
        '<rect width="900" height="536" rx="14" fill="#f7f9f6"/>',
        '<g font-family="Arial, sans-serif" fill="#203932" font-size="14">',
        '<text x="32" y="36" font-size="20" font-weight="bold">'
        "Queue length · seed 1</text>",
        '<path d="M325 31h30" stroke="#506a62" stroke-width="2" '
        'stroke-dasharray="4 4"/>',
        '<text x="363" y="36" fill="#506a62">Gap over 4 s</text>',
        '<text x="32" y="329" font-size="19" font-weight="bold">Running slots</text>',
        '<text x="184" y="329" fill="#506a62">2 s sample means</text>',
        f'<text x="{(start + end) / 2:.2f}" y="57" '
        'text-anchor="middle" fill="#86551c">Burst</text>',
    ]

    def panel(top, bottom, limit, step):
        svg.append(
            f'<rect x="{start:.2f}" y="{top}" width="{end - start:.2f}" '
            f'height="{bottom - top}" fill="#fae8c5"/>'
        )

        def y(v):
            return bottom - (bottom - top) * v / limit

        for value in range(0, limit + 1, step):
            svg.append(f'<path d="M64 {y(value)}H852" stroke="#d6e0da"/>')
            svg.append(
                f'<text x="51" y="{y(value) + 5}" text-anchor="end">{value}</text>'
            )

        return y

    queue_y = panel(68, 274, max_q, max_q // 4)
    slot_y = panel(354, 482, slots, 1)

    tick = max(20, math.ceil(max_t / 240) * 20)

    for t in range(0, max_t + 1, tick):
        svg.append(f'<text x="{x(t):.2f}" y="510" text-anchor="middle">{t}s</text>')

    for policy, color, label, left in [
        ("fifo", "#147968", "FIFO", 612),
        ("fair", "#5a52be", "Round robin", 708),
    ]:
        queue, windows = [], {}

        for t, q, running in series[policy]:
            queue.append((t, queue_y(q)))
            windows.setdefault(int(t // 2), []).append((t, running))

        counts = [
            (mean(t for t, _ in samples), slot_y(mean(n for _, n in samples)))
            for samples in windows.values()
        ]
        finish, _, remaining = series[policy][-1]

        counts.append((finish, slot_y(remaining)))
        svg.append(
            f'<circle cx="{x(finish):.1f}" cy="{slot_y(remaining):.1f}" '
            f'r="4" fill="{color}"/>'
        )

        for data in (queue, counts):
            points = []
            previous = None
            previous_point = ""

            for t, y in data:
                point = f"{x(t):.1f},{y:.1f}"
                gap = previous is not None and t - previous > 4

                if gap:
                    svg.append(
                        f'<path d="M{previous_point}L{point}" stroke="{color}" '
                        'stroke-width="2" stroke-dasharray="4 4"/>'
                    )

                command = "M" if gap or not points else "L"

                points.append(command + point)
                previous = t
                previous_point = point

            path = " ".join(points)

            svg.append(
                f'<path d="{path}" stroke="{color}" '
                'stroke-width="2.4" stroke-linejoin="round" fill="none"/>'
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
    text = REPORT.read_text(encoding="utf-8")

    before, _, remaining = text.partition(START)

    _, marker, after = remaining.partition(END)

    if not marker:
        raise SystemExit("REPORT.md is missing the generated table markers")

    section = build()

    CHART.write_text(queue_chart(), encoding="utf-8", newline="\n")
    REPORT.write_text(before + section + after, encoding="utf-8", newline="\n")
    print("Regenerated report/REPORT.md and report/queue.svg")


if __name__ == "__main__":
    main()
