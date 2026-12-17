"""HTTP input contracts. The durable Temporal payloads live in models."""

import json
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from . import models


class CreateJobRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "example": {
                "tenant_id": "alice",
                "idempotency_key": "review-1",
                "request": "Evaluation methods for retrieval augmented generation",
                "max_loop_iterations": 3,
            }
        },
    )

    idempotency_key: str = Field(default="", max_length=200)
    tenant_id: str = Field(max_length=128)
    request: str = Field(default="", max_length=4000)
    priority: int = 0
    job_class: str = "short"
    deadline_seconds: int = Field(default=0, ge=0, le=31_536_000)
    deadline_iso: str = ""
    max_loop_iterations: int = 3

    @field_validator("tenant_id")
    @classmethod
    def _tenant_not_empty(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("tenant_id must not be empty")
        return v.strip()

    @field_validator("job_class")
    @classmethod
    def _valid_job_class(cls, v: str) -> str:
        if v not in (models.JobClass.SHORT.value, models.JobClass.LONG.value):
            raise ValueError("job_class must be 'short' or 'long'")
        return v

    @field_validator("max_loop_iterations")
    @classmethod
    def _loop_range(cls, v: int) -> int:
        if v < 1:
            raise ValueError("max_loop_iterations must be >= 1")
        if v > 20:
            raise ValueError("max_loop_iterations too large (max 20)")
        return v

    @field_validator("priority")
    @classmethod
    def _priority_only_zero(cls, v: int) -> int:
        # Reject unsupported priorities instead of silently ignoring them.
        if v != 0:
            raise ValueError(
                "priority must be 0 (higher-priority scheduling is not implemented; rejected rather than silently ignored)"
            )
        return v

    @field_validator("deadline_iso")
    @classmethod
    def _valid_deadline(cls, v: str) -> str:
        if not v:
            return v
        try:
            dt = datetime.fromisoformat(v)
        except ValueError:
            raise ValueError("deadline_iso must be ISO-8601")
        if dt.tzinfo is None:
            raise ValueError("deadline_iso must be timezone-aware")
        return v

    @model_validator(mode="after")
    def _single_deadline(self):
        if self.deadline_iso and self.deadline_seconds:
            raise ValueError("use deadline_iso or deadline_seconds, not both")
        return self


class EventRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "example": {
                "event_id": "approve-1",
                "event_type": "approval",
                "payload": {
                    "approval_id": "<pending_approval_id>",
                    "decision": "approve",
                },
            }
        },
    )

    event_id: str = Field(min_length=1, max_length=200, pattern=r"\S")
    event_type: str
    payload: dict = Field(default_factory=dict)

    @field_validator("event_type")
    @classmethod
    def _valid_event_type(cls, v: str) -> str:
        allowed = {
            models.EventType.APPROVAL.value,
            models.EventType.CANCEL.value,
            models.EventType.TEST_EVENT.value,
        }
        if v not in allowed:
            raise ValueError(f"event_type must be one of {sorted(allowed)}")
        return v

    @model_validator(mode="after")
    def _valid_approval_payload(self):
        if len(json.dumps(self.payload)) > 8192:
            raise ValueError("payload exceeds 8192 serialized characters")
        if self.event_type == models.EventType.APPROVAL.value:
            if self.payload.get("decision") not in ("approve", "reject"):
                raise ValueError("approval decision must be 'approve' or 'reject'")
            aid = self.payload.get("approval_id")
            if not isinstance(aid, str) or not aid.strip() or len(aid) > 200:
                raise ValueError("approval requires approval_id")
        return self
