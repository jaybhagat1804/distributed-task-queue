
import json

from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    NonNegativeInt,
    PositiveInt,
    field_validator,
    model_validator,
)

from common.constants import JobStatus


def utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp."""

    return datetime.now(timezone.utc)


class Job(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    # Job identity and input
    id: UUID = Field(default_factory=uuid4)

    type: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[a-z][a-z0-9_]*$",
    )

    data: JsonValue

    # Execution state
    status: JobStatus = JobStatus.PENDING
    attempts: NonNegativeInt = 0
    max_attempts: PositiveInt

    # Current execution ownership
    worker_id: UUID | None = None
    claim_token: UUID | None = None

    # Execution outcome
    result: JsonValue = None
    error: str | None = Field(default=None, min_length=1)

    # Timestamps
    created_at: AwareDatetime = Field(
        default_factory=utc_now
    )

    started_at: AwareDatetime | None = None
    completed_at: AwareDatetime | None = None

    @field_validator(
        "created_at",
        "started_at",
        "completed_at",
    )
    @classmethod
    def normalize_timestamp(
        cls,
        value: datetime | None,
    ) -> datetime | None:

        if value is None:
            return None

        return value.astimezone(timezone.utc)

    @field_validator("data", "result")
    @classmethod
    def validate_json_value(
        cls,
        value: JsonValue,
    ) -> JsonValue:

        json.dumps(value, allow_nan=False)

        return value

    @model_validator(mode="after")
    def validate_job_state(self) -> "Job":

        if self.attempts > self.max_attempts:
            raise ValueError(
                "Attempts cannot exceed max_attempts."
            )

        if self.status == JobStatus.PENDING:

            if self.attempts >= self.max_attempts:
                raise ValueError(
                    "Pending job has no remaining attempts."
                )

            if self.started_at is not None:
                raise ValueError(
                    "Pending job cannot have a start timestamp."
                )

            if (self.attempts > 0) != (self.error is not None):
                raise ValueError(
                    "A retried pending job must have a failure reason."
                )

        else:

            if self.attempts == 0:
                raise ValueError(
                    "A claimed job must have at least one attempt."
                )

            if self.started_at is None:
                raise ValueError(
                    "A claimed job requires a start timestamp."
                )

        if self.status == JobStatus.RUNNING:

            if self.worker_id is None or self.claim_token is None:
                raise ValueError(
                    "Running job requires a worker and claim token."
                )

        else:

            if self.worker_id is not None or self.claim_token is not None:
                raise ValueError(
                    "Only running jobs can have active ownership."
                )

        terminal = self.status in (
            JobStatus.DONE,
            JobStatus.FAILED,
        )

        if terminal != (self.completed_at is not None):
            raise ValueError(
                "Only terminal jobs require a completion timestamp."
            )

        if self.status != JobStatus.DONE and self.result is not None:
            raise ValueError(
                "Only completed jobs can have a result."
            )

        if self.status == JobStatus.FAILED:

            if self.attempts != self.max_attempts:
                raise ValueError(
                    "Failed job must have exhausted its attempts."
                )

            if self.error is None:
                raise ValueError(
                    "Failed job requires an error message."
                )

        if self.status in (
            JobStatus.RUNNING,
            JobStatus.DONE,
        ) and self.error is not None:

            raise ValueError(
                "Running or completed jobs cannot have an error."
            )

        return self

    def to_redis_hash(self) -> dict[str, str]:
        """Serialize the job into Redis-compatible fields."""

        values = self.model_dump(
            mode="json",
            exclude={"data", "result"},
        )

        record = {
            key: "" if value is None else str(value)
            for key, value in values.items()
        }

        record["data"] = json.dumps(
            self.data,
            allow_nan=False,
        )

        record["result"] = json.dumps(
            self.result,
            allow_nan=False,
        )

        return record

    @classmethod
    def from_redis_hash(
        cls,
        record: dict[str, str],
    ) -> "Job":
        """Reconstruct a validated Job from a Redis hash."""

        if not record:
            raise ValueError("Job record is empty.")

        missing_fields = set(cls.model_fields) - set(record)

        if missing_fields:
            raise ValueError(
                f"Missing job fields: {sorted(missing_fields)}"
            )

        values: dict[str, Any] = dict(record)

        values["data"] = json.loads(record["data"])
        values["result"] = json.loads(record["result"])

        nullable_fields = (
            "worker_id",
            "claim_token",
            "error",
            "started_at",
            "completed_at",
        )

        for field in nullable_fields:
            if values[field] == "":
                values[field] = None

        return cls.model_validate(values)
