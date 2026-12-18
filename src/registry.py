import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .config import REGISTRY_DB
from .models import REJECTED_STATE, TERMINAL_STATES, JobState

FINAL = (*sorted(TERMINAL_STATES), REJECTED_STATE)


class JobRegistry:
    def __init__(self, db_path: Path = REGISTRY_DB):
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False, timeout=30)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                idempotency_key TEXT UNIQUE,
                tenant_id TEXT,
                job_class TEXT,
                priority INTEGER,
                created_iso TEXT,
                deadline_iso TEXT,
                status TEXT,
                started_iso TEXT,
                completed_iso TEXT,
                error TEXT,
                spec_json TEXT
            )"""
        )
        # A crash after accepting HTTP input must not strand an unsignaled job.
        # Only new submissions enter this table. Never resubmit legacy jobs.
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS pending_submissions (
                job_id TEXT PRIMARY KEY REFERENCES jobs(job_id)
            )"""
        )
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS job_views (
                job_id TEXT PRIMARY KEY REFERENCES jobs(job_id),
                status TEXT NOT NULL,
                details TEXT NOT NULL,
                draft TEXT
            )"""
        )
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS finished_steps (
                id INTEGER PRIMARY KEY,
                job_id TEXT NOT NULL,
                step TEXT NOT NULL,
                attempt INTEGER NOT NULL,
                duration_s REAL NOT NULL,
                outcome TEXT NOT NULL,
                finished_iso TEXT NOT NULL
            )"""
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS steps_by_job ON finished_steps(job_id, id)"
        )
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS publications (
                publication_id TEXT PRIMARY KEY,
                content TEXT,
                created_at REAL
            )"""
        )
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY,
                job_id TEXT,
                event_type TEXT,
                payload TEXT,
                received_iso TEXT,
                outcome TEXT,
                delivery_count INTEGER DEFAULT 0,
                awaiting_approval INTEGER DEFAULT NULL
            )"""
        )
        # Append-only delivery log: one row per delivered attempt (including
        # redeliveries of the same event_id), so redeliveries are countable.
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS event_deliveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT,
                job_id TEXT,
                event_type TEXT,
                payload TEXT,
                received_iso TEXT,
                outcome TEXT,
                attempt_no INTEGER,
                awaiting_approval INTEGER DEFAULT NULL
            )"""
        )
        # Per-job accumulated "processed work": wall-clock seconds of activity
        # execution (all attempts) per job, aggregated per tenant for a
        # resource-fairness share that is independent of completed-job counts.
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS job_work (
                job_id TEXT PRIMARY KEY,
                tenant_id TEXT,
                work_seconds REAL,
                attempts INTEGER
            )"""
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS by_event ON event_deliveries(event_id, id)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS by_job ON event_deliveries(job_id, id)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS pending ON event_deliveries(id) "
            "WHERE outcome='delivering'"
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def create_or_get(self, key: str, spec: dict) -> tuple[str, bool, Optional[dict]]:
        """Atomically insert a job keyed by idempotency_key, or return the existing
        canonical job. Returns (job_id, created, existing_row). Safe under concurrent
        POSTs with the same key: exactly one insert wins, the rest see the existing row.
        """
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "INSERT OR IGNORE INTO jobs (job_id, idempotency_key, "
                    "tenant_id, job_class, priority, "
                    "created_iso, deadline_iso, status, "
                    "spec_json) VALUES (?,?,?,?,?,?,?,?,?)",
                    (
                        spec["job_id"],
                        key,
                        spec["tenant_id"],
                        spec["job_class"],
                        spec["priority"],
                        spec["created_iso"],
                        spec["deadline_iso"],
                        JobState.QUEUED.value,
                        json.dumps(spec),
                    ),
                )
                if cur.rowcount:
                    self._conn.execute(
                        "INSERT INTO pending_submissions VALUES (?)", (spec["job_id"],)
                    )
                    self._conn.commit()
                    return spec["job_id"], True, None
                self._conn.commit()
                row = self._conn.execute(
                    "SELECT * FROM jobs WHERE idempotency_key=?", (key,)
                ).fetchone()
                return row["job_id"], False, dict(row)
            except Exception:
                self._conn.rollback()
                raise

    def pending_submissions(self) -> list[dict]:
        """Return the original durable input for each unacknowledged submit."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT jobs.* FROM pending_submissions JOIN jobs USING (job_id) "
                "ORDER BY jobs.rowid"
            ).fetchall()
            return [dict(row) for row in rows]

    def confirm_submission(self, job_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "DELETE FROM pending_submissions WHERE job_id=?", (job_id,)
            )

    def get_by_idempotency_key(self, key: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE idempotency_key=?", (key,)
            ).fetchone()
            return dict(row) if row else None

    def get(self, job_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE job_id=?", (job_id,)
            ).fetchone()
            return dict(row) if row else None

    def update_status(
        self,
        job_id: str,
        status: str,
        error: str = "",
        started_iso: str = "",
        completed_iso: str = "",
        details: dict | None = None,
        draft: str | None = None,
    ) -> bool:
        with self._lock:
            fields = ["status=?"]
            args = [status]
            if error:
                fields.append("error=?")
                args.append(error)
            if started_iso:
                fields.append("started_iso=COALESCE(started_iso, ?)")
                args.append(started_iso)
            if completed_iso:
                fields.append("completed_iso=?")
                args.append(completed_iso)
            args.append(job_id)
            if details is not None and (
                details.get("job_id") != job_id or details.get("state") != status
            ):
                raise ValueError("Projection identity or state mismatch")
            # A delayed/retried Activity cannot reopen a finished job.
            placeholders = ",".join("?" for _ in FINAL)
            with self._conn:
                # Even if the original signal response was lost, a projection
                # from a worker proves that the scheduler received this job.
                if status != JobState.QUEUED:
                    self._conn.execute(
                        "DELETE FROM pending_submissions WHERE job_id=?", (job_id,)
                    )
                cursor = self._conn.execute(
                    f"UPDATE jobs SET {', '.join(fields)} WHERE job_id=? "
                    f"AND status NOT IN ({placeholders})",
                    (*args, *FINAL),
                )
                if cursor.rowcount == 0:
                    return False
                # The approval view is committed atomically with WAITING_EVENT.
                # Never serve an obsolete draft after leaving the wait.
                if details is not None:
                    self._conn.execute(
                        "INSERT OR REPLACE INTO job_views VALUES (?, ?, ?, ?)",
                        (
                            job_id,
                            status,
                            json.dumps(details),
                            draft if status == JobState.WAITING_EVENT else None,
                        ),
                    )
                else:
                    self._conn.execute(
                        "DELETE FROM job_views WHERE job_id=?", (job_id,)
                    )
                return True

    def job_view(self, job_id: str) -> dict | None:
        """Only read a snapshot matching the current committed job state."""
        with self._lock:
            row = self._conn.execute(
                "SELECT details, draft FROM job_views JOIN jobs USING(job_id, status) "
                "WHERE job_id=?",
                (job_id,),
            ).fetchone()
        if row is None:
            return None
        return {"details": json.loads(row["details"]), "draft": row["draft"]}

    def list_all(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM jobs ORDER BY created_iso"
            ).fetchall()
            return [dict(r) for r in rows]

    @staticmethod
    def _flag(value: bool | None) -> int | None:
        """SQLite has no tri-state bool: keep None distinct from False."""
        if value is None:
            return None
        return 1 if value else 0

    def _append_delivery(
        self,
        event_id: str,
        job_id: str,
        event_type: str,
        payload: dict,
        received_iso: str,
        outcome: str,
        awaiting_approval: bool | None,
    ) -> int:
        """Append one delivery row and keep the event's delivery_count in sync.
        Caller holds the transaction and the connection lock."""
        self._conn.execute(
            "UPDATE events SET delivery_count = delivery_count + 1 WHERE event_id=?",
            (event_id,),
        )
        attempt = self._conn.execute(
            "SELECT COUNT(*) AS n FROM event_deliveries WHERE event_id=?", (event_id,)
        ).fetchone()["n"]
        cur = self._conn.execute(
            "INSERT INTO event_deliveries (event_id, job_id, event_type, payload, "
            "received_iso, outcome, attempt_no, awaiting_approval) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (
                event_id,
                job_id,
                event_type,
                json.dumps(payload),
                received_iso,
                outcome,
                attempt + 1,
                self._flag(awaiting_approval),
            ),
        )
        return int(cur.lastrowid)

    def log_event(
        self,
        event_id: str,
        job_id: str,
        event_type: str,
        payload: dict,
        received_iso: str,
        outcome: str,
    ) -> int:
        """Record one event delivery and return its delivery-log row id.

        Each event ID has a single identity row. Repeated deliveries append
        attempts to the delivery log and increment the identity row's counter.
        """
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "INSERT OR IGNORE INTO events (event_id, job_id, event_type, "
                    "payload, received_iso, outcome, delivery_count) "
                    "VALUES (?,?,?,?,?,?,0)",
                    (
                        event_id,
                        job_id,
                        event_type,
                        json.dumps(payload),
                        received_iso,
                        outcome,
                    ),
                )
                did = self._append_delivery(
                    event_id, job_id, event_type, payload, received_iso, outcome, None
                )
                self._conn.commit()
                return did
            except Exception:
                self._conn.rollback()
                raise

    def update_delivery_outcome(self, delivery_id: int, outcome: str) -> None:
        """Refine the outcome of a previously logged delivery (used after the API
        confirms what the workflow actually did with the event). Keeps the delivery
        log's outcome in sync without re-counting the delivery."""
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE event_deliveries SET outcome=? "
                "WHERE id=? AND outcome='delivering'",
                (outcome, delivery_id),
            )
            self._conn.execute(
                "UPDATE events SET outcome=? WHERE outcome='delivering' "
                "AND event_id=(SELECT event_id FROM event_deliveries WHERE id=?)",
                (outcome, delivery_id),
            )

    def register_event(
        self,
        event_id: str,
        job_id: str,
        event_type: str,
        payload: dict,
        received_iso: str,
        awaiting_approval: bool | None = None,
        initial_outcome: str = "delivering",
    ):
        """Register and append an event delivery in one SQLite transaction.

        Concurrent calls are serialized. Conflicting envelopes are rejected before
        signaling, and approval eligibility is reused on redelivery.

        Return (status, delivery_id, previous_outcome, awaiting_approval).
        Signal a new event or an unconfirmed redelivery. A confirmed duplicate
        reuses its outcome. Reusing an ID across jobs or changing the envelope
        returns a conflict with no new delivery.
        """
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT * FROM events WHERE event_id=?", (event_id,)
                ).fetchone()
                if row is not None:
                    if row["job_id"] != job_id:
                        self._conn.rollback()
                        return ("conflict_cross_job", None, None, None)
                    try:
                        stored = json.loads(row["payload"])
                    except Exception:
                        stored = {}
                    if row["event_type"] != event_type or json.dumps(
                        stored, sort_keys=True
                    ) != json.dumps(payload, sort_keys=True):
                        self._conn.rollback()
                        return ("conflict_envelope_mismatch", None, None, None)
                    # Preserve the first registration's approval eligibility.
                    canonical = (
                        None
                        if row["awaiting_approval"] is None
                        else bool(row["awaiting_approval"])
                    )
                    prev_outcome = row["outcome"]
                    did = self._append_delivery(
                        event_id,
                        job_id,
                        event_type,
                        payload,
                        received_iso,
                        "delivering"
                        if prev_outcome == "delivering"
                        else "deduplicated",
                        canonical,
                    )
                    self._conn.commit()
                    return ("redelivery", did, prev_outcome, canonical)
                self._conn.execute(
                    "INSERT INTO events (event_id, job_id, event_type, payload, "
                    "received_iso, outcome, delivery_count, awaiting_approval) "
                    "VALUES (?,?,?,?,?,?,0,?)",
                    (
                        event_id,
                        job_id,
                        event_type,
                        json.dumps(payload),
                        received_iso,
                        initial_outcome,
                        self._flag(awaiting_approval),
                    ),
                )
                did = self._append_delivery(
                    event_id,
                    job_id,
                    event_type,
                    payload,
                    received_iso,
                    initial_outcome,
                    awaiting_approval,
                )
                self._conn.commit()
                return ("new", did, None, awaiting_approval)
            except Exception:
                self._conn.rollback()
                raise

    def get_events(self, job_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM events WHERE job_id=? ORDER BY received_iso", (job_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def pending_deliveries(self) -> list[dict]:
        """The transactional OUTBOX: every delivery recorded in SQLite but not yet
        confirmed (outcome == "delivering"). Replayed after an API crash so an event
        written to SQLite but never signaled (or signaled but not confirmed) is
        delivered on recovery."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM event_deliveries WHERE outcome='delivering' ORDER BY id"
            ).fetchall()
            return [dict(r) for r in rows]

    def get_event_deliveries(self, job_id: str | None = None) -> list[dict]:
        """Append-only delivery log, oldest first."""
        with self._lock:
            if job_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM event_deliveries ORDER BY id"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM event_deliveries WHERE job_id=? ORDER BY id",
                    (job_id,),
                ).fetchall()
            return [dict(r) for r in rows]

    def activity_summary(self, job_id: str, limit: int) -> dict:
        """Bound the activity panel independently of a job's lifetime."""
        with self._lock:
            work = self._conn.execute(
                "SELECT attempts, work_seconds FROM job_work WHERE job_id=?",
                (job_id,),
            ).fetchone()
            steps = self._conn.execute(
                "SELECT step, attempt, duration_s, outcome, finished_iso "
                "FROM finished_steps WHERE job_id=? ORDER BY id DESC LIMIT ?",
                (job_id, limit + 1),
            ).fetchall()
            deliveries = self._conn.execute(
                "SELECT event_id, event_type, outcome, received_iso, attempt_no "
                "FROM event_deliveries WHERE job_id=? ORDER BY id DESC LIMIT ?",
                (job_id, limit + 1),
            ).fetchall()
        return {
            "job_id": job_id,
            "finished_attempts": work["attempts"] if work else 0,
            "work_seconds": round(work["work_seconds"], 3) if work else 0,
            "steps": [dict(row) for row in steps[:limit]],
            "has_earlier_steps": len(steps) > limit,
            "deliveries": [dict(row) for row in deliveries[:limit]],
            "has_earlier": len(deliveries) > limit,
        }

    def count_redeliveries(self) -> int:
        """Total number of extra deliveries beyond the first for each event_id."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(SUM(CASE WHEN delivery_count > 1 THEN "
                "delivery_count - 1 ELSE 0 END), 0) AS n FROM events"
            ).fetchone()
            return int(row["n"])

    def record_work(
        self,
        job_id: str,
        seconds: float,
        *,
        step: str = "",
        attempt: int = 1,
        outcome: str = "completed",
    ) -> None:
        """Accumulate activity execution time for a job (per-tenant work tally)."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT tenant_id FROM jobs WHERE job_id=?", (job_id,)
                ).fetchone()
                tenant = row["tenant_id"] if row else ""
                if step:
                    self._conn.execute(
                        "INSERT INTO finished_steps "
                        "(job_id, step, attempt, duration_s, outcome, finished_iso) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (
                            job_id,
                            step,
                            attempt,
                            seconds,
                            outcome,
                            datetime.now(timezone.utc).isoformat(),
                        ),
                    )
                self._conn.execute(
                    "INSERT INTO job_work (job_id, tenant_id, "
                    "work_seconds, attempts) VALUES (?,?,?,1) "
                    "ON CONFLICT(job_id) DO UPDATE SET "
                    "work_seconds = work_seconds + excluded.work_seconds, "
                    "attempts = attempts + 1",
                    (job_id, tenant, seconds),
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def get_publication(self, job_id: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT content FROM publications WHERE publication_id=?", (job_id,)
            ).fetchone()
            return row["content"] if row else None

    def publish(self, publication_id: str, content: str, created_at: float) -> dict:
        """Idempotent durable publication: INSERT OR IGNORE on a UNIQUE
        publication_id. A retry (even across worker restarts or overlapping
        activity attempts) returns the original record instead of duplicating.
        """
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "INSERT OR IGNORE INTO publications (publication_id, "
                    "content, created_at) VALUES (?,?,?)",
                    (publication_id, content, created_at),
                )
                self._conn.commit()
                if cur.rowcount:
                    return {
                        "publication_id": publication_id,
                        "created_at": created_at,
                        "duplicate": False,
                    }
                row = self._conn.execute(
                    "SELECT created_at FROM publications WHERE publication_id=?",
                    (publication_id,),
                ).fetchone()
                return {
                    "publication_id": publication_id,
                    "created_at": row["created_at"],
                    "duplicate": True,
                }
            except Exception:
                self._conn.rollback()
                raise


def count_publications(db_path: Path, job_id: str) -> int:
    if not Path(db_path).exists():
        return 0
    conn = sqlite3.connect(str(db_path), timeout=10)
    try:
        row = conn.execute(
            "SELECT COUNT(*) AS n FROM publications WHERE publication_id=?", (job_id,)
        ).fetchone()
        return int(row[0])
    finally:
        conn.close()


def read_work_totals(db_path: Path) -> dict:
    """Standalone reader of the per-tenant processed-work tally for a registry db,
    so experiments can compute processed_work_share without holding a live handle.
    """
    if not Path(db_path).exists():
        return {}
    conn = sqlite3.connect(str(db_path), timeout=10)
    try:
        rows = conn.execute(
            "SELECT tenant_id, SUM(work_seconds) AS w, SUM(attempts) "
            "AS a FROM job_work GROUP BY tenant_id"
        ).fetchall()
        return {
            r[0]: {"work_seconds": r[1] or 0.0, "attempts": r[2] or 0} for r in rows
        }
    except sqlite3.OperationalError:
        return {}
    finally:
        conn.close()
