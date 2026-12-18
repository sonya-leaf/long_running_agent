import argparse
import csv
import hashlib
import json
import random
import sqlite3
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

from src import metrics as met
from src import runner
from src.api_client import HarnessClient
from src.registry import read_work_totals

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "load"
MEASUREMENTS = ROOT / "report" / "measurements" / "literature_summary"

USERS = ["alice", "bob", "carol"]
# Enough outstanding HTTP requests to keep the 80 ms schedule during an
# admission stall. The server independently limits unfinished jobs.
MAX_IN_FLIGHT = 64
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


def submit_stream(client, workload, policy, seed, start, deadline, stopped):
    """Offer jobs on the clock, even while earlier admissions await replies."""

    def submit(planned, user, job_class, identity):
        offered = time.monotonic() - start
        requests = 0
        while not stopped.is_set():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Admission timed out for {identity}")
            requests += 1
            result = client.create_job(
                tenant_id=user,
                idempotency_key=identity,
                job_class=job_class,
                max_loop_iterations=1,
            )
            if result["status"] in (500, 503):
                stopped.wait(0.2)
                continue
            if result["status"] not in (200, 202, 429):
                raise RuntimeError(f"Unexpected admission response: {result}")
            return {
                "planned_s": planned,
                "offered_s": round(offered, 5),
                "answered_s": round(time.monotonic() - start, 5),
                "http_attempts": requests,
                "admission_status": result["status"],
            }
        raise InterruptedError(f"Stopped admission for {identity}")

    # Bounded parallelism also covers the simultaneous contention workload.
    # Record actual dispatch time in the worker, including any pool delay.
    with ThreadPoolExecutor(
        max_workers=MAX_IN_FLIGHT, thread_name_prefix="arrival"
    ) as pool:
        submissions = {}
        for planned, user, job_class, key in workload:
            if stopped.wait(max(0, start + planned - time.monotonic())):
                break
            identity = f"{policy}-{seed}-{key}"
            submissions[identity] = pool.submit(
                submit, planned, user, job_class, identity
            )
        return {key: future.result() for key, future in submissions.items()}


def job_measurements(rows, submissions, db_path):
    """Join client times and worker measurements without exposing request text."""
    with sqlite3.connect(db_path) as db:
        work = {
            job: (seconds, count)
            for job, seconds, count in db.execute(
                "SELECT job_id, work_seconds, attempts FROM job_work"
            )
        }
        published = {
            job for (job,) in db.execute("SELECT publication_id FROM publications")
        }
    for row in rows:
        row.update(submissions[row["idempotency_key"]])
        row["work_s"], row["attempts"] = work.get(row["job_id"], (0, 0))
        row["publications"] = int(row["job_id"] in published)
        if row["publications"] != int(row["status"] == "SUCCEEDED"):
            raise RuntimeError(f"Unexpected publication for {row['job_id']}")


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
    output_dir: Path = MEASUREMENTS,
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
    snap_path = output_dir / snap_name
    snap_path.parent.mkdir(parents=True, exist_ok=True)
    violations = []
    stopped = threading.Event()
    pool = ThreadPoolExecutor(max_workers=1)
    t_start = time.monotonic()
    deadline = t_start + timeout
    sender = pool.submit(
        submit_stream, c, workload, policy, seed, t_start, deadline, stopped
    )
    try:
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
            drained = 0
            # Keep the last sample with full capacity and a backlog.
            last_overload_share = None
            overload_seconds = {}
            last_overload_running = 0
            while True:
                if time.monotonic() >= deadline:
                    # The workload was NOT fully drained within the window. This is a
                    # FAILED run, not a valid measurement: report the unfinished jobs
                    # and raise so no partial result is persisted.
                    stuck = _non_terminal(c)
                    raise RuntimeError(
                        f"{run_tag} timed out after {timeout}s. "
                        f"Unfinished: {stuck[:20]}"
                    )
                if sender.done():
                    sender.result()  # propagate any admission failure immediately
                try:
                    snap = c.load()
                except Exception:
                    snap = None
                if snap:
                    wcsv.writerow(
                        [
                            round(time.monotonic() - t_start, 2),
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
                        overload_seconds = {u: v["work_seconds"] for u, v in wt.items()}
                        last_overload_running = snap.get("running_total", 0)
                    # Fully drained iff the whole workload is terminal AND the scheduler
                    # has nothing queued/running/waiting (active_total == 0). Require a
                    # few consecutive clean snapshots so we never stop on a transient.
                    if sender.done() and snap["active_total"] == 0 and _all_terminal(c):
                        drained += 1
                    else:
                        drained = 0
                    if drained >= 4:
                        break
                time.sleep(0.05)
        rows = c.list_jobs()
        if len(rows) != len(workload):
            raise RuntimeError(f"Expected {len(workload)} jobs, received {len(rows)}")
        submissions = sender.result()
        job_measurements(rows, submissions, run_dir / "registry.db")
        rejected_429 = sum(row["admission_status"] == 429 for row in rows)
        work = read_work_totals(run_dir / "registry.db")
        res = met.compute_metrics(rows, work_by_user=work)
        lag = [r["offered_s"] - r["planned_s"] for r in rows]
        res["offer_delay_p95"] = round(met.pct(lag, 0.95), 5)
        latency = [r["answered_s"] - r["offered_s"] for r in rows]
        res["admission_latency_p95"] = round(met.pct(latency, 0.95), 5)
        res["max_in_flight"] = MAX_IN_FLIGHT
        res["http_retries"] = sum(r["http_attempts"] - 1 for r in rows)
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
            "planned_s",
            "offered_s",
            "answered_s",
            "http_attempts",
            "admission_status",
            "work_s",
            "attempts",
            "publications",
        ]
        with (output_dir / res["jobs_file"]).open("w", newline="") as stream:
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
        res["during_overload_work_seconds_by_user"] = overload_seconds
        if violations or res["overall"]["succeeded"] + rejected_429 != len(workload):
            raise RuntimeError(
                f"{run_tag}: incorrect terminal states or concurrency violations"
            )
        return res
    finally:
        stopped.set()
        pool.shutdown()
        appr.stop()
        appr.join()
        c.close()
        w.stop()
        api.stop()
        # do not leave a stale scheduler for the next run
        runner.terminate_scheduler(scheduler_id)
        runner.cleanup_task_queue(task_queue)  # 0 running workflows after the run


def run_rejection(seed: int, ql=4, n=40, output_dir=MEASUREMENTS) -> dict:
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
        output_dir=output_dir,
    )
    res["scenario"] = "rejection"
    return res


def run_overload_pair(scenario: str, seed: int, output_dir: Path) -> dict:
    """Compare two policies using the same ordered input and execution limits."""
    generator = {
        "contention": gen_contention_workload,
        "sustained": gen_sustained_workload,
        "sustained_fairness": gen_sustained_imbalanced_workload,
    }[scenario]
    workload = generator(seed)
    sustained = scenario != "contention"
    output = {}
    for policy in ("fifo", "fair"):
        name = f"{scenario}_{policy}"
        run = run_once(
            policy,
            seed,
            workload,
            mc=4 if sustained else 2,
            mpu=2 if sustained else 1,
            ql=200,
            timeout=300 if sustained else 240,
            name=name,
            tag=name,
            capture_overload_share=sustained,
            output_dir=output_dir,
        )
        run["scenario"] = scenario
        run["all_users_completed"] = all(
            user in run["completed_job_share_by_user"] for user in USERS
        )
        if sustained:
            run["n"] = len(workload)
            run["arrivals_monotonic"] = all(
                a[0] <= b[0] for a, b in zip(workload, workload[1:])
            )
        if scenario == "sustained":
            shares = run["processed_work_share_by_user"].values()
            run["work_share_max_delta"] = round(max(shares) - min(shares), 3)
        elif scenario == "sustained_fairness":
            shares = run["during_overload_work_share_by_user"] or {}
            run["others_got_resources"] = all(
                shares.get(user, 0) > 0 for user in ("bob", "carol")
            )
        output[policy] = run
    return output


def run_batch(
    scenario: str, seeds: list[int], policies: list[str], output_dir: Path
) -> None:
    if scenario == "load":
        results = run_comparison(seeds, policies, output_dir)
    elif scenario == "rejection":
        results = {scenario: run_rejection(seeds[0], output_dir=output_dir)}
    else:
        results = {scenario: run_overload_pair(scenario, seeds[0], output_dir)}
    path = output_dir / f"{scenario}_results.json"
    path.write_text(json.dumps(results, indent=2) + "\n")


def run_comparison(seeds, policies, output_dir):
    results = {}
    for index, seed in enumerate(seeds):
        # Alternate which policy runs first to reduce systematic order effects.
        for policy in policies if index % 2 == 0 else reversed(policies):
            result = run_once(
                policy,
                seed,
                gen_workload(seed),
                mc=4,
                mpu=3,
                ql=400,
                burst_start=40.0,
                output_dir=output_dir,
            )
            results[f"{policy}_seed{seed}"] = result
            metrics = result["overall"]
            print(
                f"{policy} seed {seed} · {metrics['succeeded']} succeeded · "
                f"{metrics['rejected']} rejected · {metrics['expired']} expired · "
                f"wait p95 {metrics['wait_p95']:.2f} s · "
                f"peak queue {result['max_queue_len']:.0f} · "
                f"{metrics['throughput_per_s']:.3f} jobs/s",
                flush=True,
            )
    return results


def main():
    parser = argparse.ArgumentParser(description="Run isolated scheduler comparisons.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--policy", choices=["fifo", "fair"])
    mode.add_argument("--both", action="store_true", help="run both policies")
    for flag, scenario in (
        ("--reject", "rejection"),
        ("--contention", "contention"),
        ("--sustained", "sustained"),
        ("--sustained-fairness", "sustained_fairness"),
    ):
        mode.add_argument(flag, dest="scenario", action="store_const", const=scenario)
    parser.add_argument(
        "--seeds", help="Comma-separated comparison seeds or one overload seed"
    )
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    scenario = args.scenario or "load"
    default_seeds = [1, 2, 3] if scenario == "load" else [1]
    try:
        seeds = [int(s) for s in args.seeds.split(",")] if args.seeds else default_seeds
    except ValueError:
        parser.error("Provide comma-separated integer seeds")
    if len(set(seeds)) != len(seeds):
        parser.error("Each seed must be unique")
    if scenario != "load" and len(seeds) != 1:
        parser.error("Overload scenarios accept one seed")
    policies = [args.policy] if args.policy else ["fifo", "fair"]
    custom = args.policy or seeds != default_seeds
    target = args.output_dir or (DATA / "manual" if custom else MEASUREMENTS)
    target.mkdir(parents=True, exist_ok=True)
    # Keep incomplete runs away from the previous observations. Publish CSV
    # files first so a summary never refers to measurements still in staging.
    with TemporaryDirectory(dir=target, prefix=".staging-") as staging:
        output = Path(staging)
        run_batch(scenario, seeds, policies, output)
        for item in sorted(output.iterdir(), key=lambda p: p.suffix):
            item.replace(target / item.name)
    print(f"Wrote {scenario} measurements in {target}")


if __name__ == "__main__":
    main()
