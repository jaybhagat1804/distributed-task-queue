import pytest

from worker.registry import (
    TaskRegistry,
    UnknownTaskError,
    TaskPayloadError,
    TaskExecutionError,
)

from worker.tasks import (
    add_task,
    build_task_registry,
)


# --------------------------------------------------
# Task Registry Fixture
# --------------------------------------------------

@pytest.fixture
def registry():

    return build_task_registry()


# --------------------------------------------------
# Test 1: Registered Task Types
# --------------------------------------------------

def test_supported_task_types(registry):

    assert registry.supported_types() == [
        "add",
        "echo",
        "fail",
        "multiply",
        "sleep",
    ]


# --------------------------------------------------
# Test 2: Registration Check
# --------------------------------------------------

def test_is_registered(registry):

    assert registry.is_registered("add")

    assert registry.is_registered("multiply")

    assert not registry.is_registered("unknown")


# --------------------------------------------------
# Test 3: ADD Task
# --------------------------------------------------

@pytest.mark.parametrize(
    "data, expected",
    [
        ({"a": 10, "b": 20}, 30),

        ({"a": -5, "b": 5}, 0),

        ({"a": 1.5, "b": 2.5}, 4.0),

        ({"a": 0, "b": 0}, 0),
    ],
)
def test_add_task(registry, data, expected):

    assert registry.execute(
        "add",
        data,
    ) == expected


# --------------------------------------------------
# Test 4: MULTIPLY Task
# --------------------------------------------------

@pytest.mark.parametrize(
    "data, expected",
    [
        ({"a": 5, "b": 6}, 30),

        ({"a": -5, "b": 6}, -30),

        ({"a": 10, "b": 0}, 0),

        ({"a": 1.5, "b": 2}, 3.0),
    ],
)
def test_multiply_task(registry, data, expected):

    assert registry.execute(
        "multiply",
        data,
    ) == expected


# --------------------------------------------------
# Test 5: SLEEP Task
# --------------------------------------------------

def test_sleep_task(registry, monkeypatch):

    called_durations = []

    def fake_sleep(seconds):

        called_durations.append(seconds)

    monkeypatch.setattr(
        "worker.tasks.time.sleep",
        fake_sleep,
    )

    result = registry.execute(
        "sleep",
        {"seconds": 3},
    )

    assert result == {
        "slept_seconds": 3.0
    }

    assert called_durations == [3.0]


# --------------------------------------------------
# Test 6: ECHO Task
# --------------------------------------------------

@pytest.mark.parametrize(
    "data",
    [
        {"message": "hello"},
        [1, 2, 3],
        "hello",
        100,
        True,
        None,
    ],
)
def test_echo_task(registry, data):

    assert registry.execute(
        "echo",
        data,
    ) == data


# --------------------------------------------------
# Test 7: Intentional Failure
# --------------------------------------------------

def test_fail_task(registry):

    with pytest.raises(
        TaskExecutionError,
        match="Intentional task execution failure",
    ):

        registry.execute("fail", {})


# --------------------------------------------------
# Test 8: Unknown Task
# --------------------------------------------------

def test_unknown_task(registry):

    with pytest.raises(UnknownTaskError):

        registry.execute(
            "unknown_task",
            {},
        )


# --------------------------------------------------
# Test 9: Invalid Arithmetic Payload
# --------------------------------------------------

@pytest.mark.parametrize(
    "task_type",
    ["add", "multiply"],
)
@pytest.mark.parametrize(
    "data",
    [
        {"a": 10},

        {"b": 20},

        {"a": "10", "b": 20},

        {"a": True, "b": 20},

        {"a": 10, "b": 20, "c": 30},

        {"a": float("nan"), "b": 20},

        [],
    ],
)
def test_invalid_arithmetic_payload(
    registry,
    task_type,
    data,
):

    with pytest.raises(TaskPayloadError):

        registry.execute(
            task_type,
            data,
        )


# --------------------------------------------------
# Test 10: Invalid Sleep Payload
# --------------------------------------------------

@pytest.mark.parametrize(
    "data",
    [
        {"seconds": -1},

        {"seconds": 61},

        {"seconds": "3"},

        {"seconds": True},

        {},

        {"seconds": 3, "extra": True},
    ],
)
def test_invalid_sleep_payload(registry, data):

    with pytest.raises(TaskPayloadError):

        registry.execute(
            "sleep",
            data,
        )


# --------------------------------------------------
# Test 11: Invalid FAIL Payload
# --------------------------------------------------

def test_invalid_fail_payload(registry):

    with pytest.raises(TaskPayloadError):

        registry.execute(
            "fail",
            {"unexpected_argument": True},
        )


# --------------------------------------------------
# Test 12: Duplicate Task Registration
# --------------------------------------------------

def test_duplicate_registration(registry):

    with pytest.raises(ValueError):

        registry.register(
            "add",
            add_task,
        )


# --------------------------------------------------
# Test 13: Invalid Task Name
# --------------------------------------------------

@pytest.mark.parametrize(
    "task_type",
    [
        "",
        "ADD",
        "123task",
        "invalid-task",
        "invalid task",
    ],
)
def test_invalid_task_name(task_type):

    registry = TaskRegistry()

    with pytest.raises(ValueError):

        registry.register(
            task_type,
            add_task,
        )


# --------------------------------------------------
# Test 14: Non-callable Task Handler
# --------------------------------------------------

def test_non_callable_handler():

    registry = TaskRegistry()

    with pytest.raises(TypeError):

        registry.register(
            "invalid",
            None,
        )


# --------------------------------------------------
# Test 15: Unexpected Task Error
# --------------------------------------------------

def test_unexpected_task_error():

    registry = TaskRegistry()

    def broken_handler(data):

        raise RuntimeError(
            "Unexpected failure."
        )

    registry.register(
        "broken",
        broken_handler,
    )

    with pytest.raises(TaskExecutionError):

        registry.execute(
            "broken",
            {},
        )


# --------------------------------------------------
# Test 16: Invalid Task Result
# --------------------------------------------------

@pytest.mark.parametrize(
    "invalid_result",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
        {1, 2, 3},
    ],
)
def test_invalid_task_result(invalid_result):

    registry = TaskRegistry()

    def invalid_handler(data):

        return invalid_result

    registry.register(
        "invalid_result",
        invalid_handler,
    )

    with pytest.raises(TaskExecutionError):

        registry.execute(
            "invalid_result",
            {},
        )