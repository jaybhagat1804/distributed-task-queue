import time
from typing import TypeVar

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    ValidationError,
)

from worker.registry import (
    TaskRegistry,
    TaskPayloadError,
    TaskExecutionError,
)


PayloadModel = TypeVar(
    "PayloadModel",
    bound=BaseModel,
)


# --------------------------------------------------
# Task Input Schemas
# --------------------------------------------------

class TaskPayload(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        allow_inf_nan=False,
    )


class ArithmeticPayload(TaskPayload):

    a: int | float

    b: int | float


class SleepPayload(TaskPayload):

    seconds: float = Field(
        ge=0,
        le=60,
    )


class FailPayload(TaskPayload):

    pass


# --------------------------------------------------
# Payload Validation Helper
# --------------------------------------------------

def validate_payload(
    schema: type[PayloadModel],
    data: JsonValue,
    task_type: str,
) -> PayloadModel:

    try:

        return schema.model_validate(data)

    except ValidationError as exc:

        raise TaskPayloadError(
            f"Invalid input for task '{task_type}'."
        ) from exc


# --------------------------------------------------
# ADD Task
# --------------------------------------------------

def add_task(data: JsonValue) -> JsonValue:

    payload = validate_payload(
        ArithmeticPayload,
        data,
        "add",
    )

    return payload.a + payload.b


# --------------------------------------------------
# MULTIPLY Task
# --------------------------------------------------

def multiply_task(data: JsonValue) -> JsonValue:

    payload = validate_payload(
        ArithmeticPayload,
        data,
        "multiply",
    )

    return payload.a * payload.b


# --------------------------------------------------
# SLEEP Task
# --------------------------------------------------

def sleep_task(data: JsonValue) -> JsonValue:

    payload = validate_payload(
        SleepPayload,
        data,
        "sleep",
    )

    time.sleep(payload.seconds)

    return {
        "slept_seconds": payload.seconds
    }


# --------------------------------------------------
# ECHO Task
# --------------------------------------------------

def echo_task(data: JsonValue) -> JsonValue:

    return data


# --------------------------------------------------
# FAIL Task
# --------------------------------------------------

def fail_task(data: JsonValue) -> JsonValue:

    validate_payload(
        FailPayload,
        data,
        "fail",
    )

    raise TaskExecutionError(
        "Intentional task execution failure."
    )


# --------------------------------------------------
# Build Default Task Registry
# --------------------------------------------------

def build_task_registry() -> TaskRegistry:

    registry = TaskRegistry()

    registry.register("add", add_task)

    registry.register("multiply", multiply_task)

    registry.register("sleep", sleep_task)

    registry.register("echo", echo_task)

    registry.register("fail", fail_task)

    return registry