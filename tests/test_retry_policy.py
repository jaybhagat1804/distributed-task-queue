import pytest

from pydantic import ValidationError

from common.config import Settings
from common.retry_policy import RetryPolicy


# --------------------------------------------------
# Test 1: Exponential Backoff Calculation
# --------------------------------------------------

@pytest.mark.parametrize(
    "attempts,max_attempts,expected_delay",
    [
        (1, 3, 2),
        (2, 3, 4),
        (3, 3, None),
        (1, 1, None),
        (4, 10, 16),
        (5, 10, 32),
        (6, 10, 60),
        (1000000, 1000001, 60),
    ],
)
def test_exponential_backoff(
    attempts,
    max_attempts,
    expected_delay,
):

    policy = RetryPolicy(
        base_delay_seconds=2,
        max_delay_seconds=60,
        multiplier=2,
    )

    delay = policy.delay_for_attempt(
        attempts=attempts,
        max_attempts=max_attempts,
    )

    assert delay == expected_delay


# --------------------------------------------------
# Test 2: Custom Retry Configuration
# --------------------------------------------------

def test_custom_retry_policy():

    policy = RetryPolicy(
        base_delay_seconds=5,
        max_delay_seconds=100,
        multiplier=3,
    )

    delays = [

        policy.delay_for_attempt(
            attempts=attempt,
            max_attempts=6,
        )

        for attempt in range(1, 7)
    ]

    assert delays == [
        5,
        15,
        45,
        100,
        100,
        None,
    ]


# --------------------------------------------------
# Test 3: Invalid Retry Policy Configuration
# --------------------------------------------------

@pytest.mark.parametrize(
    "base_delay,multiplier,max_delay",
    [
        (0, 2, 60),
        (2, 1, 60),
        (2, 11, 60),
        (10, 2, 5),
        (True, 2, 60),
        (2, 2, 86401),
    ],
)
def test_invalid_retry_policy(
    base_delay,
    multiplier,
    max_delay,
):

    with pytest.raises(ValueError):

        RetryPolicy(
            base_delay_seconds=base_delay,
            max_delay_seconds=max_delay,
            multiplier=multiplier,
        )


# --------------------------------------------------
# Test 4: Invalid Attempt Values
# --------------------------------------------------

@pytest.mark.parametrize(
    "attempts,max_attempts",
    [
        (0, 3),
        (-1, 3),
        (4, 3),
        (1, 0),
        (True, 3),
        (1, 3.0),
    ],
)
def test_invalid_attempt_values(
    attempts,
    max_attempts,
):

    policy = RetryPolicy(
        base_delay_seconds=2,
        max_delay_seconds=60,
        multiplier=2,
    )

    with pytest.raises(ValueError):

        policy.delay_for_attempt(
            attempts=attempts,
            max_attempts=max_attempts,
        )


# --------------------------------------------------
# Test 5: Construct Retry Policy From Settings
# --------------------------------------------------

def test_retry_policy_from_settings():

    settings = Settings(
        _env_file=None,
        retry_base_delay_seconds=3,
        retry_backoff_multiplier=4,
        retry_max_delay_seconds=120,
    )

    policy = RetryPolicy.from_settings(
        settings
    )

    assert policy.base_delay_seconds == 3

    assert policy.multiplier == 4

    assert policy.max_delay_seconds == 120

    assert policy.delay_for_attempt(
        attempts=1,
        max_attempts=5,
    ) == 3

    assert policy.delay_for_attempt(
        attempts=2,
        max_attempts=5,
    ) == 12

    assert policy.delay_for_attempt(
        attempts=3,
        max_attempts=5,
    ) == 48


# --------------------------------------------------
# Test 6: Invalid Settings Configuration
# --------------------------------------------------

@pytest.mark.parametrize(
    "base_delay,multiplier,max_delay",
    [
        (0, 2, 60),
        (2, 1, 60),
        (2, 11, 60),
        (10, 2, 5),
        (2, 2, 86401),
    ],
)
def test_invalid_retry_settings(
    base_delay,
    multiplier,
    max_delay,
):

    with pytest.raises(ValidationError):

        Settings(
            _env_file=None,
            retry_base_delay_seconds=base_delay,
            retry_backoff_multiplier=multiplier,
            retry_max_delay_seconds=max_delay,
        )


# --------------------------------------------------
# Test 7: Environment Variable Overrides
# --------------------------------------------------

def test_retry_environment_overrides(
    monkeypatch,
):

    monkeypatch.setenv(
        "DTQ_RETRY_BASE_DELAY_SECONDS",
        "5",
    )

    monkeypatch.setenv(
        "DTQ_RETRY_BACKOFF_MULTIPLIER",
        "3",
    )

    monkeypatch.setenv(
        "DTQ_RETRY_MAX_DELAY_SECONDS",
        "100",
    )

    settings = Settings(
        _env_file=None
    )

    policy = RetryPolicy.from_settings(
        settings
    )

    assert policy.base_delay_seconds == 5

    assert policy.multiplier == 3

    assert policy.max_delay_seconds == 100

    assert policy.delay_for_attempt(
        attempts=2,
        max_attempts=5,
    ) == 15