import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MEASUREMENTS = ROOT / "report" / "measurements" / "literature_summary"

LOAD_RUNS = [f"{p}_seed{s}" for p in ("fifo", "fair") for s in (1, 2, 3)]
GROUPS = [f"{u}:{c}" for u in ("alice", "bob", "carol") for c in ("short", "long")]
USERS = ["alice", "bob", "carol"]

_errors: list[str] = []


def _fail(msg: str) -> None:
    _errors.append(msg)


def _load(name: str):
    p = MEASUREMENTS / name
    if not p.exists():
        _fail(f"missing measurement file: {name}")
        return None
    try:
        return json.loads(p.read_text())
    except Exception as e:
        _fail(f"invalid JSON in {name}: {e}")
        return None


def _validate_load() -> None:
    data = _load("load_results.json")
    if data is None:
        return
    if "rejection" in data:
        _fail("load_results.json must NOT contain a 'rejection' key (rejection must live in rejection_results.json)")
    missing = [k for k in LOAD_RUNS if k not in data]
    if missing:
        _fail(f"load_results.json missing runs: {missing}")
        return
    for run in LOAD_RUNS:
        r = data[run]
        ov = r.get("overall") or {}
        if ov.get("n", 0) <= 0:
            _fail(f"{run}: overall.n missing/zero")
        for key in ("succeeded", "rejected", "expired", "completed", "throughput_per_s"):
            if key not in ov:
                _fail(f"{run}: overall.{key} missing")
        bg = r.get("by_group") or {}
        for g in GROUPS:
            gd = bg.get(g)
            if gd is None:
                _fail(f"{run}: by_group missing {g}")
                continue
            if gd.get("n_wait", 0) < 20:
                _fail(f"{run}: {g} n_wait={gd.get('n_wait')} < 20")
            for key in ("wait_p50", "wait_p95", "wait_max", "complete_p50", "complete_p95", "complete_max"):
                if key not in gd:
                    _fail(f"{run}: {g}.{key} missing")
        cshare = r.get("completed_job_share_by_user")
        if not cshare:
            _fail(f"{run}: completed_job_share_by_user missing")
        elif not _approx1(cshare):
            _fail(
                f"{run}: completed_job_share_by_user sums to {sum(cshare.values()):.3f} (should be ~1)")
        pshare = r.get("processed_work_share_by_user")
        if not pshare:
            _fail(f"{run}: processed_work_share_by_user missing")
        elif not _approx1(pshare):
            _fail(
                f"{run}: processed_work_share_by_user sums to {sum(pshare.values()):.3f} (should be ~1)")
        if r.get("concurrency_violations"):
            _fail(f"{run}: {len(r['concurrency_violations'])} concurrency violations")
        snap = r.get("snapshot_file")
        if not snap or not (MEASUREMENTS / snap).exists():
            _fail(f"{run}: snapshot_file {snap} missing")
        if "max_queue_len" not in r:
            _fail(f"{run}: max_queue_len missing")
        # Numeric steady -> burst -> recovery confirmation.
        phases = r.get("phases") or {}
        if not phases.get("queue_grew_during_burst"):
            _fail(
                f"{run}: phases.queue_grew_during_burst not true (burst must push the queue above steady)")
        if not phases.get("recovery_drained"):
            _fail(
                f"{run}: phases.recovery_drained not true (queue must drain back to 0 in recovery)")
        # Every load run contains exactly the three experiment tenants.
        # and never an empty tenant (a "" tenant would corrupt the work-share metric).
        tenants = r.get("tenants") or []
        if "" in tenants:
            _fail(f"{run}: empty tenant_id present")
        if sorted(tenants) != sorted(USERS):
            _fail(f"{run}: tenants={tenants} (expected exactly {sorted(USERS)})")


def _validate_rejection() -> None:
    data = _load("rejection_results.json")
    if data is None:
        return
    rej = data.get("rejection")
    if rej is None:
        _fail("rejection_results.json missing 'rejection' key")
        return
    if rej.get("scenario") != "rejection":
        _fail("rejection scenario flag missing")
    if rej.get("rejected_api_429", 0) <= 0:
        _fail(
            f"rejection: rejected_api_429={rej.get('rejected_api_429')} (expected > 0)")


def _validate_failures() -> None:
    data = _load("failures_results.json")
    if data is None:
        return
    for s in ("S0_baseline_no_failure", "S1_transient_retry_success", "S2_transient_exhausted",
              "S3_permanent", "S4_lost_ack", "S5_restart_between_steps", "S6_restart_during_call",
              "S7_max_steps_exhausted", "S8_recovery_between_steps", "S9_config_snapshot_replay"):
        if s not in data:
            _fail(f"failures_results.json missing {s}")
    s7 = data.get("S7_max_steps_exhausted")
    if s7 and s7.get("state") != "FAILED":
        _fail(f"S7 state={s7.get('state')} (expected FAILED for MAX_STEPS)")
    if s7 and "max steps exceeded" not in (s7.get("error") or ""):
        _fail(f"S7 error={s7.get('error')} (expected 'max steps exceeded (N)')")
    # S2 uses max_attempts=2 and reports exactly two attempts.
    s2 = data.get("S2_transient_exhausted")
    if not s2:
        _fail("failures_results.json missing S2_transient_exhausted")
    elif s2.get("max_attempts_configured") != 2:
        _fail(
            f"S2 max_attempts_configured={s2.get('max_attempts_configured')} (expected 2)")
    elif s2.get("search_attempts") != 2:
        _fail(
            f"S2 search_attempts={s2.get('search_attempts')} (expected exactly 2 with max_attempts=2)")
    elif s2.get("search_attempt_numbers") != [1, 2]:
        _fail(
            f"S2 search_attempt_numbers={s2.get('search_attempt_numbers')} (expected [1, 2])")
    # Recovery metric consistency: attempt=2 must yield extra_calls >= 1,
    # and the recovery timing must be split from the restored-worker-ready instant.
    s5 = data.get("S5_restart_between_steps")
    s6 = data.get("S6_restart_during_call")
    s8 = data.get("S8_recovery_between_steps")
    for name, s in (("S5", s5), ("S6", s6), ("S8", s8)):
        rec = (s or {}).get("recovery") or {}
        if "kill_to_ready_s" not in rec or "ready_to_first_activity_s" not in rec:
            _fail(f"{name}: recovery block must split kill_to_ready and ready_to_first_activity")
    if s5 and (s5.get("recovery_summary") or {}).get("extra_calls") != 0:
        _fail(
            f"S5 extra_calls={s5.get('recovery_summary', {}).get('extra_calls')} (expected 0: between steps, no re-run)")
    if s6 and (s6.get("recovery_summary") or {}).get("extra_calls", 0) < 1:
        _fail(
            f"S6 extra_calls={(s6.get('recovery_summary') or {}).get('extra_calls')} (expected >= 1: a step was retried)")
    if s6 and not any(len(v) > 1 for v in (s6.get("attempts") or {}).values()):
        _fail("S6: no step has attempt >= 2 (expected an interrupted activity retried)")
    if s8 and not s8.get("plan_search_not_rerun"):
        _fail("S8: plan_search was re-run after restart (expected not re-run)")
    if s8 and not s8.get("search_ran_once"):
        _fail(
            "S8: search did not run exactly once after restart (expected attempt [1])")
    if s8 and not s8.get("auto_continued"):
        _fail("S8: next activity did not auto-start after restart")
    # S5 is a stop strictly BETWEEN steps (no in-flight activity); S8 is between
    # activities (a genuine workflow boundary); S6 is DURING an activity — so S5
    # must have 0 re-runs and S6 >= 1, proving the two kill cases are distinguished.
    s9 = data.get("S9_config_snapshot_replay")
    if s9 and not s9.get("honored_creation_config"):
        _fail(f"S9: replay did not honor the creation-time config (state={s9.get('state')}, "
              f"error={s9.get('error')}) — restart with a different MAX_STEPS changed the job")


def _validate_events() -> None:
    data = _load("events_results.json")
    if data is None:
        return
    e1 = data.get("E1_approve_on_time") or {}
    if e1.get("terminal") != "SUCCEEDED" or e1.get("publications") != 1:
        _fail(
            f"E1 terminal={e1.get('terminal')} publications={e1.get('publications')} (expected SUCCEEDED/1)")
    e2 = data.get("E2_no_approval_timeout") or {}
    if e2.get("state") != "TIMED_OUT":
        _fail(f"E2 state={e2.get('state')} (expected TIMED_OUT)")
    e3 = data.get("E3_duplicate_event") or {}
    if e3.get("publications") != 1:
        _fail(
            f"E3 publications={e3.get('publications')} (expected 1, no duplicate publication)")
    if e3.get("dedup_table_rows_for_event") != 1:
        _fail(f"E3 dedup rows={e3.get('dedup_table_rows_for_event')} (expected 1)")
    if e3.get("delivery_log_rows_for_event") != 2:
        _fail(
            f"E3 delivery rows={e3.get('delivery_log_rows_for_event')} (expected 2, one redelivery)")
    # API-level dedup intercepts a duplicate before the
    # workflow (duplicate_api_outcome == "deduplicated"), so the workflow sees it
    # once and the duplicate adds no extra logical transition/publication. The
    # durable dedup proof is the API outcome plus the registry (1 dedup row, 2
    # delivery rows) — NOT the workflow's in-memory dup_events counter.
    if e3.get("duplicate_api_outcome") != "deduplicated":
        _fail(
            f"E3 duplicate_api_outcome={e3.get('duplicate_api_outcome')} (expected 'deduplicated')")
    # E3 is deduplicated at the API/SQLite layer: the duplicate event_id is
    # intercepted BEFORE it is signaled to the workflow, so the workflow records
    # ZERO duplicates (workflow_dup_events=0) even though the delivery log still
    # shows 2 rows (one redelivery) and the workflow performs one logical processing
    # (1 dedup row, 1 publication).
    if e3.get("workflow_dup_events") != 0:
        _fail(f"E3 workflow_dup_events={e3.get('workflow_dup_events')} (expected 0: "
              "dedup happens at the API/SQLite layer, the workflow never sees the duplicate)")
    # The duplicate delivery of the same event_id must not add an extra logical
    # transition: it is deduplicated (one dedup row, one publication).
    if e3.get("dedup_table_rows_for_event") != 1 or e3.get("publications") != 1:
        _fail("E3: duplicate event created extra logical transition/publication")
    e4 = data.get("E4_approval_after_cancel") or {}
    if not e4.get("terminal_immutable"):
        _fail("E4: terminal state mutated by a late approval")
    e7 = data.get("E7_race_with_barrier") or {}
    if not e7.get("valid_terminal"):
        _fail(f"E7 final state {e7.get('final_state')} is not a valid terminal state")
    if not e7.get("pre_race_non_terminal"):
        _fail(
            f"E7 fired from terminal state {e7.get('pre_race_state')} (precondition violated)")
    if not e7.get("terminal_immutable"):
        _fail("E7: terminal state mutated after terminal")
    if e7.get("terminal_transitions") != 1:
        _fail(
            f"E7 terminal_transitions={e7.get('terminal_transitions')} (expected exactly 1)")
    if not e7.get("publications_single_or_none"):
        _fail(f"E7 publications={e7.get('publications')} (expected 0 or 1)")
    if not e7.get("deadline_elapsed_during_race"):
        _fail("E7 deadline_elapsed_during_race=false (the deadline must elapse during the race)")
    if not e7.get("step_completion_during_race"):
        _fail("E7 step_completion_during_race=false (an already-started Activity must complete during the race)")
    ts = e7.get("timestamps_since_race", {})
    for k in ("approve_at", "cancel_at", "deadline_at", "deadline_elapsed_at", "terminal_transition_at"):
        if ts.get(k) is None:
            _fail(f"E7: race timestamp missing: {k}")
    # Events after termination are counted but cannot mutate terminal state.
    em = data.get("event_metrics") or {}
    if em.get("terminal_mutations", 0) != 0:
        _fail(
            f"event_metrics.terminal_mutations={em.get('terminal_mutations')} (must be 0: terminal is immutable)")
    # Every outbox delivery must reach a final classification.
    if data.get("incomplete_deliveries", 0) != 0:
        _fail(
            f"events incomplete_deliveries={data.get('incomplete_deliveries')} (outbox must be empty; every delivery confirmed)")
    if "terminal_events" not in em or "duplicate" not in em or "late" not in em or "invalid" not in em:
        _fail("event_metrics missing classification counters (duplicate/late/invalid/terminal_events)")
    if em.get("redeliveries", 0) < 1:
        _fail(
            f"event_metrics.redeliveries={em.get('redeliveries')} (E3 must record >= 1 redelivery)")
    # Redelivery and dedup outcome are separate metrics, not a sum.
    if em.get("deduplicated_events", 0) < 1:
        _fail(
            f"event_metrics.deduplicated_events={em.get('deduplicated_events')} (E3 must record >= 1)")
    if em.get("duplicate", 0) != em.get("deduplicated_events", 0):
        _fail(
            f"event_metrics.duplicate={em.get('duplicate')} != deduplicated_events={em.get('deduplicated_events')} (must match; redelivery is not double-counted)")
    lat = data.get("event_to_terminal_latency") or {}
    for key in ("n", "p50", "p95"):
        if key not in lat:
            _fail(f"event_to_terminal_latency missing {key}")
    for block in ("cancel_to_stop_latency", "cancel_to_terminal_latency"):
        b = data.get(block) or {}
        if "p50" not in b or "p95" not in b:
            _fail(f"{block} missing p50/p95")


def _validate_real_llm() -> None:
    example = MEASUREMENTS / "example_summary.md"
    if (MEASUREMENTS / "real_llm_results.json").exists() and (
            not example.exists() or not example.read_text(encoding="utf-8").strip()):
        _fail("missing self-contained real-model example_summary.md")
    if not (MEASUREMENTS / "real_llm_results.json").exists():
        # A missing real-LLM artifact is allowed when no API key is configured;
        # explicitly skip ONLY this check with a clear notice.
        print("SKIP: real_llm_results.json absent (requires LLM_API_KEY + "
              "LLM_PROVIDER=deepseek; run `make exp-real-llm`). Skipping the "
              "real-LLM validation check.")
        return
    data = _load("real_llm_results.json")
    if data is None:
        return
    if data.get("state") != "SUCCEEDED":
        _fail(f"real-llm state={data.get('state')} (expected SUCCEEDED)")
    if data.get("publication") is None:
        _fail("real-llm has no publication")
    if not data.get("report_path"):
        _fail("real-llm report_path is empty (must point at the generated report file)")
    llm = data.get("llm") or {}
    if (llm.get("calls") or 0) <= 0 or (llm.get("total_tokens") or 0) <= 0:
        _fail(f"real-llm llm stats incomplete: {llm}")
    # The real run records its provenance and differs from the mock output.
    ev = data.get("evidence") or {}
    if not ev.get("real_output_confirmed"):
        _fail("real-llm report looks like the mock template, not a real model output")
    if not ev.get("authenticated_request"):
        _fail("real-llm: no per-call authenticated_request=true record (missing key evidence)")
    if not ev.get("mock_difference"):
        _fail("real-llm: report does not differ from the mock (mock_difference=false)")
    per_call = llm.get("per_call") or []
    if not per_call or not all(r.get("authenticated") for r in per_call):
        _fail("real-llm: per-call records must all carry authenticated=true")
    if not all(r.get("provider") == "deepseek" for r in per_call):
        _fail("real-llm: per-call records must record provider=deepseek")
    if "model" not in data or "provider" not in data:
        _fail("real-llm: provider/model not recorded on the top-level result")
    # Cost must not be an unexplained null: either it is a number, or cost_reason
    # explicitly explains why it is unknown.
    if data.get("cost") is None and not data.get("cost_reason"):
        _fail("real-llm: cost is null with no cost_reason explaining why it is unknown")


def _validate_report_sync() -> None:
    """Report tables must match a fresh regeneration from raw JSON. Rebuild
    the AUTO-TABLES block and fail if the committed REPORT differs, so the report can
    never drift from the measurements."""
    try:
        from experiments import report_gen
    except Exception as e:  # pragma: no cover
        _fail(f"could not import report_gen: {e}")
        return
    report = ROOT / "report" / "REPORT.md"
    if not report.exists():
        _fail("report/REPORT.md missing")
        return
    content = report.read_text()
    start = content.find("<!-- AUTO-TABLES:START -->")
    end = content.find("<!-- AUTO-TABLES:END -->")
    if start == -1 or end == -1:
        _fail("REPORT missing AUTO-TABLES markers")
        return
    end += len("<!-- AUTO-TABLES:END -->")
    current = content[start:end]
    regenerated = report_gen.build()
    # Without a real-LLM artifact, exclude only that table from sync validation.
    if not (MEASUREMENTS / "real_llm_results.json").exists():
        marker = "### Real LLM run (DeepSeek)"
        end_marker = "<!-- AUTO-TABLES:END -->"
        current = _strip_tail_section(current, marker, end_marker)
        regenerated = _strip_tail_section(regenerated, marker, end_marker)
        print("SKIP: real_llm_results.json absent — excluding the real-LLM table "
              "from the REPORT auto-tables sync (requires LLM_API_KEY).")
    if current != regenerated:
        _fail("REPORT AUTO-TABLES block is stale; run `make report-gen` to sync with raw JSON")


def _strip_tail_section(block: str, marker: str, end_marker: str) -> str:
    """Remove everything from `marker` (inclusive) up to (but excluding) the last
    `end_marker` in `block`; used to drop a trailing table section (e.g. the
    real-LLM table) before comparing two auto-tables blocks."""
    i = block.find(marker)
    if i == -1:
        return block
    j = block.rfind(end_marker)
    if j == -1 or j < i:
        return block[:i]
    return block[:i] + block[j:]


def _validate_contention() -> None:
    data = _load("contention_results.json")
    if data is None:
        return
    ct = data.get("contention") or {}
    snaps = []
    for pol in ("fifo", "fair"):
        r = ct.get(pol) or {}
        if not r.get("all_users_completed"):
            _fail(f"contention[{pol}]: not all users completed (starvation?)")
        if r.get("concurrency_violations"):
            _fail(
                f"contention[{pol}]: {len(r['concurrency_violations'])} concurrency violations")
        pshare = r.get("processed_work_share_by_user") or {}
        if pshare and not _approx1(pshare):
            _fail(
                f"contention[{pol}]: processed_work_share sums to {sum(pshare.values()):.3f}")
        snaps.append(r.get("snapshot_file"))
    if len(set(snaps)) != len(snaps):
        _fail(
            f"contention: policies share a snapshot_file {snaps} (each policy must write its own CSV)")


def _validate_sustained() -> None:
    """Validate the continuous three-user sustained-overload scenario.
    users. Both FIFO and fair must complete everything (no starvation), respect the
    concurrency limits, reject nothing (ql high), and give each user a near-equal
    processed-work share."""
    data = _load("sustained_results.json")
    if data is None:
        return
    sus = data.get("sustained") or {}
    if not sus:
        _fail("sustained_results.json missing 'sustained' key")
        return
    snaps = []
    for pol in ("fifo", "fair"):
        r = sus.get(pol) or {}
        ov = r.get("overall") or {}
        if not r.get("all_users_completed"):
            _fail(f"sustained[{pol}]: not all users completed (starvation?)")
        if r.get("concurrency_violations"):
            _fail(
                f"sustained[{pol}]: {len(r['concurrency_violations'])} concurrency violations")
        if ov.get("rejected", 0) != 0:
            _fail(
                f"sustained[{pol}]: {ov.get('rejected')} rejections (expected 0 with ql high)")
        if ov.get("completed", 0) != r.get("n"):
            _fail(
                f"sustained[{pol}]: completed={ov.get('completed')} != n={r.get('n')}")
        if not r.get("arrivals_monotonic"):
            _fail(f"sustained[{pol}]: arrival timestamps are not monotonic")
        pshare = r.get("processed_work_share_by_user") or {}
        if pshare and not _approx1(pshare):
            _fail(
                f"sustained[{pol}]: processed_work_share sums to {sum(pshare.values()):.3f}")
        delta = r.get("work_share_max_delta")
        if delta is not None and delta > 0.1:
            _fail(
                f"sustained[{pol}]: processed-work-share delta={delta} (users not treated fairly?)")
        snaps.append(r.get("snapshot_file"))
    if len(set(snaps)) != len(snaps):
        _fail(
            f"sustained: policies share a snapshot_file {snaps} (each policy must write its own CSV)")


def _validate_sustained_fairness() -> None:
    """Validate fairness when Alice submits about three times as many
    tasks as bob/carol, yet during sustained overload (before full drain) the OTHER
    users must still receive a NON-ZERO processed-work share under BOTH FIFO and fair
    (no starvation / no monopolization), all users complete, and nothing rejects."""
    data = _load("sustained_fairness_results.json")
    if data is None:
        return
    sus = data.get("sustained_fairness") or {}
    if not sus:
        _fail("sustained_fairness_results.json missing 'sustained_fairness' key")
        return
    snaps = []
    for pol in ("fifo", "fair"):
        r = sus.get(pol) or {}
        ov = r.get("overall") or {}
        if not r.get("all_users_completed"):
            _fail(f"sustained_fairness[{pol}]: not all users completed (starvation?)")
        if r.get("concurrency_violations"):
            _fail(
                f"sustained_fairness[{pol}]: {len(r['concurrency_violations'])} concurrency violations")
        if ov.get("rejected", 0) != 0:
            _fail(
                f"sustained_fairness[{pol}]: {ov.get('rejected')} rejections (expected 0 with ql high)")
        if ov.get("completed", 0) != r.get("n"):
            _fail(
                f"sustained_fairness[{pol}]: completed={ov.get('completed')} != n={r.get('n')}")
        if not r.get("arrivals_monotonic"):
            _fail(f"sustained_fairness[{pol}]: arrival timestamps are not monotonic")
        dov = r.get("during_overload_work_share_by_user") or {}
        if not dov:
            _fail(
                f"sustained_fairness[{pol}]: during_overload_work_share_by_user missing")
        elif not _approx1(dov):
            _fail(
                f"sustained_fairness[{pol}]: during-overload share sums to {sum(dov.values()):.3f} (should be ~1)")
        # During sustained overload, before full drain, the
        # minority users must still be getting resources — a NON-ZERO share each.
        if not r.get("others_got_resources"):
            _fail(f"sustained_fairness[{pol}]: bob/carol got zero during-overload work share "
                  f"({dov}) — an imbalanced flow must not starve the other users")
        snaps.append(r.get("snapshot_file"))
    if len(set(snaps)) != len(snaps):
        _fail(
            f"sustained_fairness: policies share a snapshot_file {snaps} (each policy must write its own CSV)")


def _validate_integration_cleanup() -> None:
    """Task 6: after the integration suite, 0 running workflows must remain on its
    unique task queue (scheduler AND all ABANDON children terminated). The suite
    records this live result; if present, the validator re-checks it. Absent when
    only the experiments were run (the integration suite is the live gate)."""
    p = MEASUREMENTS / "integration_cleanup.json"
    if not p.exists():
        return
    try:
        data = json.loads(p.read_text())
    except Exception:
        _fail("integration_cleanup.json is not valid JSON")
        return
    if data.get("leftover_running") != 0 or not data.get("ok"):
        _fail(f"integration cleanup: {data.get('leftover_running')} running workflows remain "
              f"on {data.get('task_queue')} (ABANDON children not all terminated)")


def _validate_prose_sync() -> None:
    """Guard hand-written README/REPORT claims against measured data.
    measurements must not drift from raw JSON. Checks (a) the real-LLM numbers quoted
    in REPORT §8 match real_llm_results.json, (b) the scheduler rollover statement in
    README/REPORT does NOT claim rollover happens only after full drain/quiescence,
    and (c) the E3 duplicate-event description does not claim the workflow saw the
    duplicate."""
    readme = ROOT / "README.md"
    report = ROOT / "report" / "REPORT.md"
    # The real-LLM numbers are quoted in REPORT §8 prose (README now points to it),
    # so the drift guard checks REPORT against real_llm_results.json.
    report_txt = ""
    if report.exists():
        report_txt = report.read_text()
    d = _load("real_llm_results.json") if (
        MEASUREMENTS / "real_llm_results.json").exists() else None
    if d and "<!-- HANDWRITTEN-REAL-LLM-NUMBERS -->" in report_txt:
        llm = d.get("llm") or {}
        if llm.get("calls") and f"{llm['calls']} calls" not in report_txt:
            _fail(
                f"REPORT does not quote the real-LLM '{llm['calls']} calls' from real_llm_results.json")
        if llm.get("total_tokens") and f"{llm['total_tokens']} tokens" not in report_txt:
            _fail(
                f"REPORT does not quote the real-LLM '{llm['total_tokens']} tokens' from real_llm_results.json")
        lat = llm.get("latency_seconds")
        if lat is not None and f"{round(lat, 1)}" not in report_txt:
            _fail(
                f"REPORT does not quote the real-LLM latency '{lat}' from real_llm_results.json")
    elif not d:
        print("SKIP: real_llm_results.json absent — skipping the real-LLM REPORT "
              "prose drift-guard (requires LLM_API_KEY; run `make exp-real-llm`).")
    if readme.exists():
        txt = readme.read_text()
        # A scheduler rollover runs whenever a batch completes; children are ABANDON
        # and report back across the boundary, so it is NOT deferred until drain.
        for bad in ("rollover runs only while the scheduler is quiescent",
                    "rollover runs only while the scheduler is drained",
                    "rollover runs only while the scheduler is drained (nothing"):
            if bad in txt:
                _fail(
                    f"README contains a stale scheduler-rollover-only-after-drain claim: {bad!r}")
    if report.exists():
        rtxt = report.read_text()
        for bad in ("rollover runs only while the scheduler is quiescent",
                    "rollover runs only while the scheduler is drained"):
            if bad in rtxt:
                _fail(
                    f"REPORT contains a stale scheduler-rollover-only-after-drain claim: {bad!r}")
        if "workflow_dup_events=1" in rtxt:
            _fail("REPORT states workflow_dup_events=1 (correct is 0: E3 dedup happens at the API/SQLite layer, the workflow never sees the duplicate)")


def _approx1(mapping, tol=0.02) -> bool:
    return abs(sum(mapping.values()) - 1.0) <= tol


def main() -> int:
    _validate_load()
    _validate_rejection()
    _validate_failures()
    _validate_events()
    _validate_real_llm()
    _validate_contention()
    _validate_sustained()
    _validate_sustained_fairness()
    _validate_integration_cleanup()
    _validate_report_sync()
    _validate_prose_sync()
    if _errors:
        print("VALIDATION FAILED:")
        for e in _errors:
            print("  -", e)
        return 1
    print("VALIDATION OK: 6 load runs + rejection + failures + events + real-llm artifacts complete "
          "and internally consistent; REPORT tables match raw measurements.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
