import csv
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean, median

REPORT = Path(__file__).resolve().parents[1] / "report" / "REPORT.md"
MEASUREMENTS = REPORT.parent / "measurements" / "literature_summary"
CHART = REPORT.parent / "queue.svg"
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


def summarize_attempts(step_attempts: dict) -> dict:
    """A fresh search round starts at attempt one, even for the same operation."""

    total = sum(len(v) for v in step_attempts.values())
    retries = {
        step: sum(attempt > 1 for attempt in attempts)
        for step, attempts in step_attempts.items()
    }

    extra_calls = sum(retries.values())

    return {
        "physical_calls": total,
        "logical_steps": total - extra_calls,
        "extra_calls": extra_calls,
        "repeated_steps": {
            step: len(step_attempts[step]) for step, count in retries.items() if count
        },
    }


def recovery_tables() -> str:
    blocks = load_results("controls")["blocks"]
    totals = []
    timing = []

    for case, label in (
        ("S0", "No crash"),
        ("S6", "During planning"),
        ("S8", "After planning"),
        ("S5", "Awaiting approval"),
    ):
        jobs = [block[case] for block in blocks]
        durations = [job["completion_seconds"] for job in jobs]
        differences = [
            block[case]["completion_seconds"] - block["S0"]["completion_seconds"]
            for block in blocks
        ]
        calls = [summarize_attempts(job["attempts"]) for job in jobs]

        totals.append(
            (
                f"{case} {label}",
                f"{median(durations):.2f}",
                f"{median(differences):+.2f}" if case != "S0" else "—",
                sum(call["physical_calls"] for call in calls),
                sum(len(job["finished_steps"]) for job in jobs),
                sum(call["extra_calls"] for call in calls),
                sum(job["publications"] for job in jobs),
            )
        )

        if case == "S0":
            continue

        times = [job["recovery"] for job in jobs]
        latencies = [t["ready_to_first_activity_s"] for t in times]

        timing.append(
            (
                case,
                f"{median(t['kill_to_ready_s'] for t in times):.2f}",
                f"{median(latencies):.2f}",
                f"{min(latencies):.2f}–{max(latencies):.2f}",
                f"{median(t['ready_to_waiting_s'] for t in times):.2f}",
                f"{median(t['ready_to_complete_s'] for t in times):.2f}",
            )
        )

    return "\n\n".join(
        [
            _table(
                [
                    "Interruption",
                    "Median total (s)",
                    "Median paired Δ (s)",
                    "Starts",
                    "Finishes",
                    "Retries",
                    "Publications",
                ],
                totals,
            ),
            "Restart intervals in seconds. Each column gives the median except "
            "the range, which shows the shortest and longest observed latencies.",
            _table(
                [
                    "Run",
                    "Kill → ready",
                    "Ready → first step",
                    "First-step range",
                    "Ready → observed wait",
                    "Ready → terminal",
                ],
                timing,
            ),
        ]
    )


def failures_table() -> str:
    data = load_results("failures")
    labels = {
        "S1_transient_retry_success": "S1 Transient failure",
        "S2_transient_exhausted": "S2 Retry limit",
        "S3_permanent": "S3 Permanent error",
        "S4_lost_ack": "S4 Lost publication ACK",
        "S7_max_steps_exhausted": "S7 Step limit",
        "S9_config_snapshot_replay": "S9 Changed worker settings",
    }
    rows = []

    for key, name in labels.items():
        job = data[key]
        calls = summarize_attempts(job["attempts"])
        repeated = [
            f"{step} ×{count}" for step, count in calls["repeated_steps"].items()
        ]

        rows.append(
            (
                name,
                job["state"],
                f"{job['completion_seconds']:.2f}",
                calls["physical_calls"],
                len(job["finished_steps"]),
                ", ".join(repeated) or "—",
                job["publications"],
            )
        )

    return _table(
        [
            "Scenario",
            "Outcome",
            "Total (s)",
            "Starts",
            "Finishes",
            "Retried step · attempts",
            "Publications",
        ],
        rows,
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
    repeats = em["redeliveries"]
    repeat_label = "repeat delivery" if repeats == 1 else "repeat deliveries"

    return "\n\n".join(
        [
            _table(["Scenario", "Outcome", "Publications"], rows),
            _table(["Observation", "n", "p50 s", "p95 s", "Max s"], latency),
            f"The log includes {em['total']} deliveries, with "
            f"{repeats} {repeat_label} of an existing event ID, "
            f"{em['late']} late decisions and {em['terminal_events']} deliveries "
            "after closure. It shows "
            f"**{em['invalid_transitions']} invalid "
            f"transitions** and **{em['terminal_mutations']} terminal mutations**. "
            f"The outbox has {data['incomplete_deliveries']} pending deliveries.",
        ]
    )


def policy_effect(runs: dict) -> str:
    def mean_wait(policy, users):
        return mean(
            group["wait_p95"]
            for run in runs[policy]
            for key, group in run["by_group"].items()
            if key.split(":")[0] in users
        )

    def comparison(users):
        fifo, fair = (mean_wait(policy, users) for policy in POLICIES)

        return (
            f"{fifo:.2f} s with FIFO to {fair:.2f} s with round robin "
            f"({fair / fifo - 1:+.1%})"
        )

    def change(metric):
        fifo, fair = (mean(run["overall"][metric] for run in runs[p]) for p in POLICIES)

        return f"{fair / fifo - 1:+.1%}"

    return (
        "For each policy, we calculate a separate p95 wait for each user "
        "and job class in each run, then average those percentiles.\n\n"
        f"- For **Bob and Carol combined**, the mean p95 goes from "
        f"{comparison(('bob', 'carol'))}.\n"
        f"- For **Alice**, it goes from {comparison(('alice',))}.\n\n"
        "The overall p95 uses all 200 jobs in each run. Relative to FIFO, "
        f"round robin changes the mean overall p95 by {change('wait_p95')} "
        f"and mean throughput by {change('throughput_per_s')}."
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

    return "\n\n".join(
        [
            "Each policy column averages three runs of the same "
            "[200-job workload](#workload). Rejections, "
            "timeouts, HTTP retries and violations are totals.",
            _table(header, rows),
            "![Queue length and running slots over time for seed 1](queue.svg)",
            "Shading marks the planned burst. The chart shows every queue sample "
            "and two-second averages of occupied slots. Dashed lines span gaps "
            "longer than four seconds.",
            "Offer lag measures the delay from scheduled to actual dispatch. "
            "POST latency includes admission and any retries. The last three "
            "columns show each tenant’s share of measured Activity time.",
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
            "Wait runs from creation to first execution, in seconds. Counts "
            "sum all three seeds. Each time column averages the three "
            "per-run statistics.",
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
            policy_effect(runs),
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
            f"{rejection['queue_limit']}, the API returns "
            f"**HTTP 429 for {rejection['rejected_api_429']} "
            f"of {overall['n']}** requests. "
            f"{overall['succeeded']} jobs succeed and {overall['expired']} expire.",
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


def build(text: str) -> str:
    sections = {
        "recovery": recovery_tables,
        "faults": failures_table,
        "events": events_table,
        "burst": load_tables,
        "overload": overload_table,
        "live": real_llm_table,
    }

    for name, render in sections.items():
        start = f"<!-- AUTO-TABLES:{name}:START -->"
        end = f"<!-- AUTO-TABLES:{name}:END -->"

        if text.count(start) != 1 or text.count(end) != 1:
            raise SystemExit(f"REPORT.md requires one marker pair for {name}")

        before, _, remaining = text.partition(start)
        current, marker, after = remaining.partition(end)

        if not marker or "<!-- AUTO-TABLES:" in current:
            raise SystemExit(f"Invalid marker order in REPORT.md for {name}")

        text = f"{before}{start}\n\n{render()}\n\n{end}{after}"

    return text


def main() -> None:
    text = build(REPORT.read_text(encoding="utf-8"))

    CHART.write_text(queue_chart(), encoding="utf-8", newline="\n")
    REPORT.write_text(text, encoding="utf-8", newline="\n")
    print("Regenerated report/REPORT.md and report/queue.svg")


if __name__ == "__main__":
    main()
