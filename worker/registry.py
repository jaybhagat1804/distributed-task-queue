import json
import re
from collections.abc import Callable

from pydantic import JsonValue, TypeAdapter


TaskHandler = Callable[[JsonValue], JsonValue]

_RESULT_ADAPTER = TypeAdapter(JsonValue)

_TASK_NAME_PATTERN = re.compile(
    r"^[a-z][a-z0-9_]{0,63}$"
)


# --------------------------------------------------
# Task Exceptions
# --------------------------------------------------

class TaskError(Exception):

    pass


class UnknownTaskError(TaskError):

    pass


class TaskPayloadError(TaskError):

    pass


class TaskExecutionError(TaskError):

    pass


# --------------------------------------------------
# Task Registry
# --------------------------------------------------

class TaskRegistry:

    def __init__(self) -> None:

        self._handlers: dict[str, TaskHandler] = {}


    def register(
        self,
        task_type: str,
        handler: TaskHandler,
    ) -> None:

        if not _TASK_NAME_PATTERN.fullmatch(task_type):

            raise ValueError(
                f"Invalid task type: {task_type}"
            )

        if not callable(handler):

            raise TypeError(
                "Task handler must be callable."
            )

        if task_type in self._handlers:

            raise ValueError(
                f"Task '{task_type}' is already registered."
            )

        self._handlers[task_type] = handler


    def get_handler(
        self,
        task_type: str,
    ) -> TaskHandler:

        handler = self._handlers.get(task_type)

        if handler is None:

            raise UnknownTaskError(
                f"Unknown task type: {task_type}"
            )

        return handler


    def is_registered(
        self,
        task_type: str,
    ) -> bool:

        return task_type in self._handlers


    def supported_types(self) -> list[str]:

        return sorted(self._handlers)


    def execute(
        self,
        task_type: str,
        data: JsonValue,
    ) -> JsonValue:

        handler = self.get_handler(task_type)

        try:

            result = handler(data)

        except TaskError:

            raise

        except Exception as exc:

            raise TaskExecutionError(
                f"Execution failed for task '{task_type}'."
            ) from exc

        try:

            validated_result = _RESULT_ADAPTER.validate_python(
                result,
                strict=True,
            )

            json.dumps(
                validated_result,
                allow_nan=False,
            )

        except (ValueError, TypeError, OverflowError) as exc:

            raise TaskExecutionError(
                f"Task '{task_type}' returned an invalid result."
            ) from exc

        return validated_result