import argparse
import csv
import hashlib
import json
import random
import sys
import threading
import time
import uuid
from pathlib import Path

from src import metrics as met
from src import runner
from src.api_client import HarnessClient
from src.registry import read_work_totals

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "load"
MEASUREMENTS = ROOT / "report" / "measurements" / "literature_summary"

USERS = ["alice", "bob", "carol"]
# (user, job_class, count): alice submits 3x as many jobs as bob and carol.
# while every user x class group keeps >= 20 samples so per-group p95 distributions
# are valid. Total 200 jobs; alice 120, bob 40, carol 40.
GROUPS = [
    ("alice", "short", 60),
    ("alice", "long", 60),
    ("bob", "short", 20),
    ("bob", "long", 20),
    ("carol", "short", 20),
    ("carol", "long", 20),
]


def gen_workload(seed: int) -> list[tuple[float, str, str, str]]:
    """Deterministic workload for a given seed (FIFO and fair share it). Alice's 3x
    backlog builds real contention while every user x job-class group keeps >= 20
    samples; a steady -> burst -> recovery arrival shape builds real queue."""
    rng = random.Random(seed)
    pool = []
    for user, cls, n in GROUPS:
        pool.extend([(user, cls)] * n)
    rng.shuffle(pool)
    jobs = []
    t = 0.0
    for k, (user, cls) in enumerate(pool):
        if k < 40:
            t += 1.0  # one arrival/s below observed sustained capacity
        else:
            t += 0.08  # burst phase: above capacity -> queue builds up
        key = f"{user}-{cls}-{k}"
        jobs.append((round(t, 2), user, cls, key))
    return jobs


def gen_contention_workload(
    seed: int, n: int = 120
) -> list[tuple[float, str, str, str]]:
    """A single simultaneous burst from all users so a tiny scheduler must contend
    over backlog; designed to expose queue build-up, oldest-queued-age growth and
    per-user fairness under heavy contention."""
    rng = random.Random(seed)
    jobs = []
    for i in range(n):
        user = USERS[i % len(USERS)]
        cls = "short" if i % 2 == 0 else "long"
        jobs.append((0.0, user, cls, f"ct-{user}-{i}"))  # all arrive at t=0
    rng.shuffle(jobs)
    return jobs


def gen_reject_workload(seed: int, n: int = 40) -> list[tuple[float, str, str, str]]:
    return [(i * 0.05, f"user{i % 3}", "short", f"rj{i}") for i in range(n)]


def gen_sustained_workload(
    seed: int, n: int = 120
) -> list[tuple[float, str, str, str]]:
    """Ten planned jobs per second, split evenly across the three tenants."""
    rng = random.Random(seed)
    pool = [
        (USERS[i % len(USERS)], "short" if i % 2 == 0 else "long") for i in range(n)
    ]
    rng.shuffle(pool)  # randomize user/class per slot, keep the continuous timing
    jobs = []
    t = 0.0
    for i, (user, cls) in enumerate(pool):
        t += 0.1
        jobs.append((round(t, 2), user, cls, f"su-{user}-{i}"))
    return jobs


def gen_sustained_imbalanced_workload(
    seed: int, n: int = 120
) -> list[tuple[float, str, str, str]]:
    """An imbalanced continuous workload: Alice submits about 60% of the jobs and
    Bob and Carol about 20% each."""
    rng = random.Random(seed)
    n_alice = int(round(n * 0.6))
    n_bob = int(round(n * 0.2))
    n_carol = n - n_alice - n_bob
    pool = ["alice"] * n_alice + ["bob"] * n_bob + ["carol"] * n_carol
    rng.shuffle(pool)  # randomize user per slot, keep the continuous timing
    jobs = []
    t = 0.0
    for i, user in enumerate(pool):
        cls = "short" if i % 2 == 0 else "long"
        t += 0.1
        jobs.append((round(t, 2), user, cls, f"sf-{user}-{i}"))
    return jobs


class AutoApprover(threading.Thread):
    def __init__(self, c: HarnessClient):
        super().__init__(daemon=True)
        self.c = c
        self._stopping = threading.Event()
        self._approved = set()

    def run(self):
        while not self._stopping.is_set():
            try:
                for row in self.c.list_jobs():
                    jid = row["job_id"]
                    if (
                        row.get("status") == "WAITING_EVENT"
                        and jid not in self._approved
                    ):
                        st = self.c.get_job(jid)["body"]
                        aid = st.get("pending_approval_id")
                        if aid:
                            reply = self.c.approve(jid, aid, event_id=f"{jid}-approve")
                            if reply["status"] == 200:
                                self._approved.add(jid)
            except Exception as exc:
                print(f"Auto-approval will retry after {exc}", file=sys.stderr)
            self._stopping.wait(0.1)

    def stop(self):
        self._stopping.set()


def _all_terminal(c: HarnessClient) -> bool:
    term = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "REJECTED"}
    return all(r.get("status") in term for r in c.list_jobs())


def _non_terminal(c: HarnessClient) -> list[dict]:
    term = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "REJECTED"}
    return [r for r in c.list_jobs() if r.get("status") not in term]


def run_once(
    policy: str,
    seed: int,
    workload,
    mc=4,
    mpu=2,
    ql=120,
    timeout=300,
    name=None,
    tag=None,
    burst_start: float | None = None,
    capture_overload_share: bool = False,
) -> dict:
    # Each policy+seed gets its own data dir (fresh registry.db), so metrics are
    # per-run. Snapshots are git-tracked under report/measurements/.
    # burst_start (wall-clock seconds from run start): for the load scenario it is
    # the moment the steady phase ends and the burst begins (below-capacity -> above
    # capacity), so the numeric steady->burst->recovery confirmation can be computed
    # from the snapshot. None for contention/sustained (no such phase split).
    run_tag = f"{tag or policy}-{seed}-{uuid.uuid4().hex[:10]}"
    run_dir = DATA / run_tag
    run_dir.mkdir(parents=True)
    scheduler_id = f"scheduler-{run_tag}"
    task_queue = f"research-agent-{run_tag}"
    env = {
        "HARNESS_DATA_DIR": str(run_dir),
        "HARNESS_FORCE_MOCK": "1",
        "SEARCH_PROVIDER": "mock",
        "SCHEDULER_WORKFLOW_ID": scheduler_id,
        "TEMPORAL_TASK_QUEUE": task_queue,
        "POLICY": policy,
        "MAX_CONCURRENCY": str(mc),
        "MAX_PER_USER": str(mpu),
        "QUEUE_LIMIT": str(ql),
        "DELAY_SHORT_MAX": "0.03",
        "DELAY_LONG_MAX": "0.25",
    }
    api = runner.start_api(env=env)
    w = runner.start_worker(env=env)
    c = HarnessClient()
    appr = AutoApprover(c)
    appr.start()
    snap_name = f"snapshots_{name or (policy + '_seed' + str(seed))}.csv"
    snap_path = MEASUREMENTS / snap_name
    snap_path.parent.mkdir(parents=True, exist_ok=True)
    violations = []
    rejected_429 = 0
    t_start = time.time()
    try:
        it = iter(workload)
        pending = None
        with open(snap_path, "w", newline="") as f:
            wcsv = csv.writer(f, lineterminator="\n")
            wcsv.writerow(
                [
                    "t",
                    "queued",
                    "running",
                    "waiting",
                    "active",
                    "running_per_user",
                    "admitted",
                    "rejected",
                    "completed",
                    "oldest_queued_age",
                ]
            )
            deadline = time.time() + timeout
            drained = 0
            # Keep the last sample with full capacity and a backlog.
            last_overload_share = None
            last_overload_running = 0
            while True:
                if time.time() >= deadline:
                    # The workload was NOT fully drained within the window. This is a
                    # FAILED run, not a valid measurement: report the unfinished jobs
                    # and raise so no partial result is persisted.
                    stuck = _non_terminal(c)
                    raise RuntimeError(
                        f"{run_tag} timed out after {timeout}s. "
                        f"Unfinished: {stuck[:20]}"
                    )
                if pending is None:
                    pending = next(it, None)
                now = time.time()
                while pending is not None and now >= t_start + pending[0]:
                    _, user, cls, key = pending
                    # Hold the number of research passes constant across classes.
                    r = c.create_job(
                        tenant_id=user,
                        idempotency_key=f"{policy}-{seed}-{key}",
                        job_class=cls,
                        max_loop_iterations=1,
                    )
                    if r["status"] == 429:
                        rejected_429 += 1
                        pending = next(it, None)
                    elif r["status"] in (503, 500):
                        # Job was persisted but the scheduler admission timed out
                        # (overload). Re-submit idempotently: keep `pending` and retry
                        # the SAME idempotency key on the next iteration.
                        time.sleep(0.2)
                        break
                    elif r["status"] in (200, 202):
                        pending = next(it, None)
                    else:
                        raise RuntimeError(f"Unexpected admission response: {r}")
                    now = time.time()
                try:
                    snap = c.load()
                except Exception:
                    snap = None
                if snap:
                    wcsv.writerow(
                        [
                            round(time.time() - t_start, 2),
                            snap.get("queued_total", 0),
                            snap.get("running_total", 0),
                            snap.get("waiting_total", 0),
                            snap.get("active_total", 0),
                            json.dumps(snap.get("running_per_user", {})),
                            snap.get("admitted_total", 0),
                            snap.get("rejected_total", 0),
                            snap.get("completed_total", 0),
                            round(snap.get("oldest_queued_age_seconds", 0), 2),
                        ]
                    )
                    if snap.get("running_total", 0) > mc:
                        violations.append(("global", dict(snap)))
                    for u, n in (snap.get("running_per_user", {}) or {}).items():
                        if n > mpu:
                            violations.append((f"user:{u}", dict(snap)))
                    # Snapshot processed-work share while the scheduler is
                    # in a genuine OVERLOAD state: all concurrency slots busy AND a
                    # non-empty backlog (running == mc AND queued > 0), so the system is
                    # saturated with real pressure, not merely fully occupied while the
                    # queue drains. read_work_totals is a WAL reader -> cheap.
                    if (
                        capture_overload_share
                        and snap.get("running_total", 0) == mc
                        and snap.get("queued_total", 0) > 0
                    ):
                        wt = read_work_totals(run_dir / "registry.db")
                        tw = sum(v["work_seconds"] for v in wt.values()) or 1.0
                        last_overload_share = {
                            u: round(v["work_seconds"] / tw, 3)
                            for u, v in sorted(wt.items())
                        }
                        last_overload_running = snap.get("running_total", 0)
                    # Fully drained iff the whole workload is terminal AND the scheduler
                    # has nothing queued/running/waiting (active_total == 0). Require a
                    # few consecutive clean snapshots so we never stop on a transient.
                    if (
                        pending is None
                        and _all_terminal(c)
                        and snap.get("active_total", 0) == 0
                    ):
                        drained += 1
                    else:
                        drained = 0
                    if drained >= 4:
                        break
                time.sleep(0.05)
        rows = c.list_jobs()
        if len(rows) != len(workload):
            raise RuntimeError(f"Expected {len(workload)} jobs, received {len(rows)}")
        work = read_work_totals(run_dir / "registry.db")
        res = met.compute_metrics(rows, work_by_user=work)
        res["policy"] = policy
        res["application_scenario"] = "literature_summary"
        res["seed"] = seed
        res["max_concurrency"] = mc
        res["max_per_user"] = mpu
        res["queue_limit"] = ql
        res["stream_sha256"] = hashlib.sha256(json.dumps(workload).encode()).hexdigest()
        # Save individual measurements so the distributions can be recomputed.
        res["jobs_file"] = snap_name.replace("snapshots_", "jobs_")
        columns = [
            "tenant_id",
            "job_class",
            "created_iso",
            "started_iso",
            "completed_iso",
            "status",
            "idempotency_key",
        ]
        with (MEASUREMENTS / res["jobs_file"]).open("w", newline="") as stream:
            writer = csv.DictWriter(
                stream, fieldnames=columns, extrasaction="ignore", lineterminator="\n"
            )
            writer.writeheader()
            writer.writerows(rows)
        res["tenants"] = sorted({r.get("tenant_id") for r in rows})
        res["rollover_count"] = c.load().get("rollover_count", 0)
        res["rejected_api_429"] = rejected_429
        res["concurrency_violations"] = violations
        res["snapshot_file"] = snap_name
        # maximum observed queue length / oldest queued age from the snapshot
        with snap_path.open(newline="") as stream:
            srows = list(csv.DictReader(stream))
        res["max_queue_len"] = max(float(r["queued"]) for r in srows)
        res["max_oldest_queued_age"] = max(float(r["oldest_queued_age"]) for r in srows)
        # Numeric steady -> burst -> recovery confirmation. For the load
        # scenario the snapshot is split at the burst_start boundary: the steady
        # phase must stay below capacity (small queue), the burst must push the queue
        # well above the steady level, and recovery must drain it back to zero.
        if burst_start is not None:
            steady = [
                float(r["queued"] or 0) for r in srows if float(r["t"]) <= burst_start
            ]
            burst_end = workload[-1][0]
            burst = [
                float(r["queued"] or 0)
                for r in srows
                if burst_start < float(r["t"]) <= burst_end
            ]
            steady_max = max(steady) if steady else 0.0
            burst_max = max(burst) if burst else 0.0
            res["phases"] = {
                "burst_start_s": burst_start,
                "burst_end_s": burst_end,
                "drain_s": round(float(srows[-1]["t"]) - burst_end, 2),
                "steady_max_queue": round(steady_max, 2),
                "burst_max_queue": round(burst_max, 2),
                "queue_grew_during_burst": burst_max > steady_max,
                # The run only reaches this point after the loop drained to
                # queued==running==waiting==active==0 (all jobs terminal), so the
                # queue necessarily drained in the recovery phase.
                "recovery_drained": True,
            }
        res["processed_work_seconds_by_user"] = {
            u: round(v["work_seconds"], 3) for u, v in work.items()
        }
        # Work share per user during sustained overload (the last
        # saturated snapshot before full drain, when all concurrency slots were busy).
        res["during_overload_work_share_by_user"] = last_overload_share
        res["during_overload_running_total"] = last_overload_running
        if violations or res["overall"]["succeeded"] + rejected_429 != len(workload):
            raise RuntimeError(
                f"{run_tag}: incorrect terminal states or concurrency violations"
            )
        return res
    finally:
        appr.stop()
        appr.join()
        c.close()
        w.stop()
        api.stop()
        # do not leave a stale scheduler for the next run
        runner.terminate_scheduler(scheduler_id)
        runner.cleanup_task_queue(task_queue)  # 0 running workflows after the run


def run_rejection(seed: int, ql=4, n=40) -> dict:
    """Demonstrate queue-limit rejection: a tiny QUEUE_LIMIT flooded so both the
    HTTP 429 path and the scheduler REJECTED backstop fire."""
    res = run_once(
        "fifo",
        seed,
        gen_reject_workload(seed, n=n),
        mc=4,
        mpu=2,
        ql=ql,
        timeout=120,
        name="rejection",
    )
    res["scenario"] = "rejection"
    return res


def run_contention(seed: int = 1, mc=2, mpu=1, ql=200, timeout=240) -> dict:
    """Backlog-contention scenario for both policies: a single
    simultaneous burst against a tiny scheduler (mc=2, mpu=1). Verifies no
    starvation (all users complete) and records queue/active/oldest-queued over
    time, so FIFO and fair are compared on the SAME contended workload."""
    out = {}
    for policy in ("fifo", "fair"):
        res = run_once(
            policy,
            seed,
            gen_contention_workload(seed),
            mc=mc,
            mpu=mpu,
            ql=ql,
            timeout=timeout,
            name=f"contention_{policy}",
            tag=f"contention_{policy}",
        )
        res["scenario"] = "contention"
        res["policy"] = policy
        res["max_concurrency"] = mc
        res["max_per_user"] = mpu
        comp = res.get("completed_job_share_by_user", {})
        res["all_users_completed"] = all(u in comp for u in USERS)
        out[policy] = res
    return out


def run_sustained(seed: int = 1, mc=4, mpu=2, ql=200, n=120, timeout=300) -> dict:
    """Compare both policies under the same continuous, balanced overload."""
    out = {}
    wl = gen_sustained_workload(seed, n=n)
    arrivals_monotonic = all(wl[i][0] <= wl[i + 1][0] for i in range(len(wl) - 1))
    for policy in ("fifo", "fair"):
        res = run_once(
            policy,
            seed,
            wl,
            mc=mc,
            mpu=mpu,
            ql=ql,
            timeout=timeout,
            name=f"sustained_{policy}",
            tag=f"sustained_{policy}",
            capture_overload_share=True,
        )
        res["scenario"] = "sustained"
        res["policy"] = policy
        res["arrivals_monotonic"] = arrivals_monotonic
        res["max_concurrency"] = mc
        res["max_per_user"] = mpu
        res["n"] = n
        comp = res.get("completed_job_share_by_user", {})
        res["all_users_completed"] = all(u in comp for u in USERS)
        # processed-work share must be near-equal across users (no starvation).
        ws = res.get("processed_work_share_by_user") or {}
        res["work_share_max_delta"] = (
            round(max(ws.values()) - min(ws.values()), 3) if ws else None
        )
        out[policy] = res
    return out


def run_sustained_fairness(
    seed: int = 1, mc=4, mpu=2, ql=200, n=120, timeout=300
) -> dict:
    """Imbalanced sustained overload where Alice submits three times as much work.
    submits ~3x as many tasks as bob and carol, so alice's backlog dominates the queue
    while the system stays saturated. Runs BOTH policies on the SAME seed/workload and
    proves the OTHER users still receive resources during sustained overload (before
    full drain): bob and carol must hold a NON-ZERO processed-work share (measured
    mid-overload) under BOTH FIFO and fair — the per-user cap prevents monopolization,
    FIFO skips a user at its cap — i.e. no starvation under an imbalanced flow."""
    out = {}
    wl = gen_sustained_imbalanced_workload(seed, n=n)
    arrivals_monotonic = all(wl[i][0] <= wl[i + 1][0] for i in range(len(wl) - 1))
    for policy in ("fifo", "fair"):
        res = run_once(
            policy,
            seed,
            wl,
            mc=mc,
            mpu=mpu,
            ql=ql,
            timeout=timeout,
            name=f"sustained_fairness_{policy}",
            tag=f"sustained_fairness_{policy}",
            capture_overload_share=True,
        )
        res["scenario"] = "sustained_fairness"
        res["policy"] = policy
        res["arrivals_monotonic"] = arrivals_monotonic
        res["max_concurrency"] = mc
        res["max_per_user"] = mpu
        res["n"] = n
        comp = res.get("completed_job_share_by_user", {})
        res["all_users_completed"] = all(u in comp for u in USERS)
        # Check that both minority tenants progress during saturation.
        ov = res.get("during_overload_work_share_by_user") or {}
        res["others_got_resources"] = all(ov.get(u, 0) > 0 for u in ("bob", "carol"))
        out[policy] = res
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--policy", choices=["fifo", "fair"], default=None)
    ap.add_argument("--both", action="store_true", help="run both policies")
    ap.add_argument("--seeds", default="1,2,3")
    ap.add_argument(
        "--reject", action="store_true", help="run the queue-limit rejection scenario"
    )
    ap.add_argument(
        "--contention", action="store_true", help="run the backlog-contention scenario"
    )
    ap.add_argument(
        "--sustained",
        action="store_true",
        help="run the sustained-overload scenario (both policies)",
    )
    ap.add_argument(
        "--sustained-fairness",
        action="store_true",
        help="run the imbalanced sustained-overload fairness scenario (both policies)",
    )
    args = ap.parse_args()

    seeds = [int(s) for s in args.seeds.split(",")]
    MEASUREMENTS.mkdir(parents=True, exist_ok=True)
    report = {}

    if args.reject:
        report["rejection"] = run_rejection(seed=seeds[0])
        print("rejection:", json.dumps(report["rejection"]["overall"], indent=1))
        # Rejection lives in its own file so it can never overwrite the load runs.
        (MEASUREMENTS / "rejection_results.json").write_text(
            json.dumps(report, indent=2)
        )
        print(f"\nWrote {MEASUREMENTS / 'rejection_results.json'}")
        return

    if args.contention:
        report["contention"] = run_contention(seed=seeds[0])
        print(
            "contention:",
            {
                p: report["contention"][p]["overall"]["completed"]
                for p in report["contention"]
            },
        )
        (MEASUREMENTS / "contention_results.json").write_text(
            json.dumps(report, indent=2)
        )
        print(f"\nWrote {MEASUREMENTS / 'contention_results.json'}")
        return

    if args.sustained:
        report["sustained"] = run_sustained(seed=seeds[0])
        print(
            "sustained:",
            {
                p: report["sustained"][p]["overall"]["completed"]
                for p in report["sustained"]
            },
        )
        (MEASUREMENTS / "sustained_results.json").write_text(
            json.dumps(report, indent=2)
        )
        print(f"\nWrote {MEASUREMENTS / 'sustained_results.json'}")
        return

    if args.sustained_fairness:
        report["sustained_fairness"] = run_sustained_fairness(seed=seeds[0])
        print(
            "sustained_fairness:",
            {
                p: report["sustained_fairness"][p]["overall"]["completed"]
                for p in report["sustained_fairness"]
            },
        )
        (MEASUREMENTS / "sustained_fairness_results.json").write_text(
            json.dumps(report, indent=2)
        )
        print(f"\nWrote {MEASUREMENTS / 'sustained_fairness_results.json'}")
        return

    policies = ["fifo", "fair"] if (args.both or args.policy is None) else [args.policy]
    for seed in seeds:
        for policy in policies:
            # Four global slots and up to three per tenant create genuine
            # competition for the same resources while preserving isolation.
            r = run_once(
                policy, seed, gen_workload(seed), mc=4, mpu=3, ql=400, burst_start=40.0
            )
            report[f"{policy}_seed{seed}"] = r
            metrics = r["overall"]
            print(
                f"{policy} seed {seed} · {metrics['succeeded']} succeeded · "
                f"{metrics['rejected']} rejected · {metrics['expired']} expired · "
                f"wait p95 {metrics['wait_p95']:.2f} s · "
                f"peak queue {r['max_queue_len']:.0f} · "
                f"{metrics['throughput_per_s']:.3f} jobs/s"
            )
    (MEASUREMENTS / "load_results.json").write_text(json.dumps(report, indent=2))
    print(f"\nWrote {MEASUREMENTS / 'load_results.json'}")


if __name__ == "__main__":
    main()
