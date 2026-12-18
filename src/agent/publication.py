"""Save a report atomically and register its logical publication."""

import asyncio
import time
from pathlib import Path
from tempfile import NamedTemporaryFile

from src.config import DATA_DIR

from . import PermanentError, TransientError


class ReportStore:
    def __init__(self, base: Path = DATA_DIR / "reports"):
        self.base = base
        self.base.mkdir(parents=True, exist_ok=True)

    def save(self, job_id: str, content: str) -> str:
        path = self.base / f"{job_id}.md"
        # A retry cannot expose half-written Markdown to another reader.
        with NamedTemporaryFile(
            dir=self.base, mode="w", encoding="utf-8", delete=False
        ) as tmp:
            tmp.write(content)
        Path(tmp.name).replace(path)
        return str(path)


class PublicationService:
    def __init__(self, store=None, simulate_lost_ack: bool = False):
        # store: a durable store with .publish(publication_id, content, created_at)
        # enforcing UNIQUE(publication_id) (e.g. src.storage.registry.JobRegistry).
        self._store = store
        self._simulate_lost_ack = simulate_lost_ack

    async def publish(self, publication_id: str, content: str, delay: float) -> dict:
        await asyncio.sleep(delay)
        if self._store is None:
            raise PermanentError("publication store not configured")
        rec = self._store.publish(publication_id, content, time.time())
        # Simulate "the ack was lost": raise transient only on the attempt that
        # actually committed (rec["duplicate"] == False). A retry sees the
        # durable duplicate and succeeds without re-raising.
        if self._simulate_lost_ack and not rec["duplicate"]:
            raise TransientError(
                "publication committed but acknowledgment lost (simulated)"
            )
        return {
            "publication_id": publication_id,
            "duplicate": rec["duplicate"],
            "created_at": rec["created_at"],
        }
