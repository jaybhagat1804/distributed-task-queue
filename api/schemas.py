import json
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    NonNegativeInt,
    PositiveInt,
    field_validator,
)

from common.constants import JobStatus

class JobCreateRequest(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    type: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[a-z][a-z0-9_]*$",
        description="Type of task to execute.",
    )

    data: JsonValue = Field(
        description="JSON-compatible input data for the task.",
    )

    @field_validator("data")
    @classmethod
    def validate_json_data(cls, value: JsonValue) -> JsonValue:

        json.dumps(value, allow_nan=False)

        return value

class JobResponse(BaseModel):

    model_config = ConfigDict(
        from_attributes=True,
        frozen=True,
    )

    id: UUID

    type: str

    data: JsonValue

    status: JobStatus

    attempts: NonNegativeInt

    max_attempts: PositiveInt

    result: JsonValue

    created_at: datetime

    started_at: datetime | None

    completed_at: datetime | None

class DeadLetterJobResponse(JobResponse):

    error: str

class RedriveResponse(BaseModel):

    source_job_id: UUID

    job_id: UUID

class QueueStatsResponse(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )

    pending: NonNegativeInt

    running: NonNegativeInt

    done: NonNegativeInt

    failed: NonNegativeInt

    total: NonNegativeInt

class QueueDepthsResponse(BaseModel):

    ready: int = Field(ge=0)

    processing: int = Field(ge=0)

    delayed: int = Field(ge=0)

    dead_letter: int = Field(ge=0)


class MonitoringStatsResponse(BaseModel):

    job_counts: QueueStatsResponse

    queue_depths: QueueDepthsResponse

    redriven_jobs: int = Field(ge=0)

    captured_at: datetime

class WorkerResponse(BaseModel):

    worker_id: UUID

    status: Literal["ALIVE", "EXPIRED"]

    heartbeat_ttl_ms: int | None = Field(
        ge=0
    )

    running_job_ids: list[UUID]


class WorkerCountsResponse(BaseModel):

    registered: int = Field(ge=0)

    active: int = Field(ge=0)

    expired: int = Field(ge=0)

    busy: int = Field(ge=0)

    idle: int = Field(ge=0)

    assigned_jobs: int = Field(ge=0)


class WorkerMonitoringResponse(BaseModel):

    worker_counts: WorkerCountsResponse

    workers: list[WorkerResponse]

    captured_at: datetime

class RecentJobResponse(BaseModel):

    model_config = ConfigDict(
        from_attributes=True
    )

    id: UUID

    type: str

    status: JobStatus

    attempts: int = Field(ge=0)

    max_attempts: int = Field(ge=1)

    created_at: datetime

    started_at: datetime | None = None

    completed_at: datetime | None = None