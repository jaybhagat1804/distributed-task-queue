from dataclasses import dataclass

from common.config import Settings


@dataclass(frozen=True, slots=True)
class RetryPolicy:

    base_delay_seconds: int

    max_delay_seconds: int

    multiplier: int = 2

    def __post_init__(self) -> None:

        for name, value in (
            ("base_delay_seconds", self.base_delay_seconds),
            ("max_delay_seconds", self.max_delay_seconds),
        ):

            if (
                type(value) is not int
                or not 1 <= value <= 86400
            ):

                raise ValueError(
                    f"{name} must be an integer "
                    "between 1 and 86400."
                )

        if (
            type(self.multiplier) is not int
            or not 2 <= self.multiplier <= 10
        ):

            raise ValueError(
                "Retry multiplier must be an integer "
                "between 2 and 10."
            )

        if (
            self.max_delay_seconds
            < self.base_delay_seconds
        ):

            raise ValueError(
                "Maximum retry delay cannot be "
                "less than base retry delay."
            )

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
    ) -> "RetryPolicy":

        return cls(
            base_delay_seconds=(
                settings.retry_base_delay_seconds
            ),
            max_delay_seconds=(
                settings.retry_max_delay_seconds
            ),
            multiplier=(
                settings.retry_backoff_multiplier
            ),
        )

    def delay_for_attempt(
        self,
        attempts: int,
        max_attempts: int,
    ) -> int | None:

        if (
            type(attempts) is not int
            or attempts < 1
        ):

            raise ValueError(
                "Attempts must be a positive integer."
            )

        if (
            type(max_attempts) is not int
            or max_attempts < 1
        ):

            raise ValueError(
                "Maximum attempts must be "
                "a positive integer."
            )

        if attempts > max_attempts:

            raise ValueError(
                "Attempts cannot exceed maximum attempts."
            )

        # Retry limit has been exhausted.

        if attempts == max_attempts:

            return None

        # Calculate exponential backoff.

        delay = self.base_delay_seconds

        for _ in range(attempts - 1):

            if delay >= self.max_delay_seconds:

                return self.max_delay_seconds

            delay = min(
                delay * self.multiplier,
                self.max_delay_seconds,
            )

        return delay