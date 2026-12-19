import json
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from src import models


class CreateJobRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        use_enum_values=True,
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
    priority: int = Field(default=0, ge=0, le=0)
    job_class: models.JobClass = models.JobClass.SHORT
    deadline_seconds: int = Field(default=0, ge=0, le=31_536_000)
    deadline_iso: str = ""
    max_loop_iterations: int = Field(default=3, ge=1, le=20)

    @field_validator("tenant_id")
    @classmethod
    def _tenant_not_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("tenant_id must not be empty")

        return v.strip()

    @field_validator("idempotency_key")
    @classmethod
    def _key_has_content(cls, value: str) -> str:
        if value and not value.strip():
            raise ValueError("idempotency_key cannot contain only whitespace")

        return value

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
        use_enum_values=True,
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
    event_type: models.EventType
    payload: dict = Field(default_factory=dict)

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
