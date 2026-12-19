import os
import time
import uuid

import httpx

from src.models import CLOSED_STATES


def _json(r):
    try:
        return r.json()

    except Exception:
        return {}


class HarnessClient:
    def __init__(self, base: str | None = None, timeout: float = 60.0):
        self.base = base or "http://127.0.0.1:" + os.getenv("HARNESS_API_PORT", "8000")
        self._http = httpx.Client(timeout=timeout, trust_env=False)

    def close(self):
        self._http.close()

    def create_job(
        self,
        tenant_id: str,
        idempotency_key: str = "",
        request: str = "",
        job_class: str = "short",
        deadline_seconds: int = 0,
        deadline_iso: str = "",
        max_loop_iterations: int = 3,
        priority: int = 0,
    ) -> dict:
        r = self._http.post(
            f"{self.base}/jobs",
            json={
                "idempotency_key": idempotency_key,
                "tenant_id": tenant_id,
                "request": request,
                "job_class": job_class,
                "deadline_seconds": deadline_seconds,
                "deadline_iso": deadline_iso,
                "max_loop_iterations": max_loop_iterations,
                "priority": priority,
            },
        )

        return {"status": r.status_code, "body": _json(r)}

    def get_job(self, job_id: str) -> dict:
        r = self._http.get(f"{self.base}/jobs/{job_id}")

        return {"status": r.status_code, "body": _json(r)}

    def read_report(self, job_id: str) -> str:
        response = self._http.get(f"{self.base}/jobs/{job_id}/report")

        return response.raise_for_status().text

    def activity(self, job_id: str, limit: int = 20) -> dict:
        return (
            self._http.get(
                f"{self.base}/jobs/{job_id}/activity", params={"limit": limit}
            )
            .raise_for_status()
            .json()
        )

    def list_jobs(self) -> list:
        return self._http.get(f"{self.base}/jobs").raise_for_status().json()

    def send_event(
        self, job_id: str, event_id: str, event_type: str, payload: dict | None = None
    ) -> dict:
        r = self._http.post(
            f"{self.base}/jobs/{job_id}/events",
            json={
                "event_id": event_id,
                "event_type": event_type,
                "payload": payload or {},
            },
        )

        return {"status": r.status_code, "body": r.json()}

    def cancel(self, job_id: str) -> dict:
        return self.send_event(job_id, f"cancel-{uuid.uuid4().hex}", "cancel", {})

    def approve(
        self,
        job_id: str,
        approval_id: str,
        decision: str = "approve",
        event_id: str = "",
    ) -> dict:
        return self.send_event(
            job_id,
            event_id or f"approval-{uuid.uuid4().hex}",
            "approval",
            {"approval_id": approval_id, "decision": decision},
        )

    def load(self) -> dict:
        return self._http.get(f"{self.base}/load").raise_for_status().json()

    def wait_for_terminal(
        self, job_id: str, timeout: float = 120.0, poll: float = 0.5
    ) -> dict:
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            response = self.get_job(job_id)

            if response["status"] != 200:
                raise RuntimeError(
                    f"Cannot read job {job_id} (HTTP {response['status']})"
                )

            job = response["body"]

            if job["state"] in CLOSED_STATES:
                return job

            time.sleep(poll)

        raise TimeoutError(f"job {job_id} did not reach a terminal state in {timeout}s")
