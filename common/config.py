import os
from pydantic import SecretStr
from functools import lru_cache
from pathlib import Path

from pydantic import (
    Field,
    PositiveInt,
    RedisDsn,
    model_validator,
)
from pydantic_settings import (
    BaseSettings,
    SettingsConfigDict,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class Settings(BaseSettings):

    # Redis configuration
    redis_url: RedisDsn = Field(
        default="redis://127.0.0.1:6379/0",
        repr=False,
    )

    redis_max_connections: int = Field(default=16, ge=2)
    redis_connect_timeout_seconds: PositiveInt = 2
    redis_socket_timeout_seconds: PositiveInt = 5
    redis_health_check_interval_seconds: PositiveInt = 15

    # Worker heartbeat configuration
    heartbeat_interval_seconds: PositiveInt = 3
    heartbeat_ttl_seconds: PositiveInt = 10

    # Reaper configuration
    reaper_interval_seconds: PositiveInt = 2

    # Job execution configuration
    max_attempts: PositiveInt = 3

    retry_base_delay_seconds: PositiveInt = Field(
        default=2,
        le=86400,
    )

    retry_backoff_multiplier: int = Field(
        default=2,
        ge=2,
        le=10,
    )

    retry_max_delay_seconds: PositiveInt = Field(
        default=60,
        le=86400,
    )

    scheduler_interval_seconds: float = Field(
        default=0.5,
        gt=0,
        le=60,
        allow_inf_nan=False,
    )

    scheduler_batch_size: int = Field(
        default=100,
        ge=1,
        le=1000,
    )

    dlq_admin_token: SecretStr | None = None

    worker_poll_interval_seconds: float = Field(
        default=0.5,
        gt=0,
        le=60,
        allow_inf_nan=False,
    )

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        env_prefix="DTQ_",
        extra="forbid",
        frozen=True,
    )

    @model_validator(mode="after")
    def validate_heartbeat_config(self) -> "Settings":

        if (
            self.heartbeat_ttl_seconds
            < 2 * self.heartbeat_interval_seconds
        ):
            raise ValueError(
                "Heartbeat TTL must be at least twice "
                "the heartbeat interval."
            )
        if (
            self.retry_max_delay_seconds
            < self.retry_base_delay_seconds
        ):

            raise ValueError(
                "Retry maximum delay must be greater than "
                "or equal to the retry base delay."
            )

        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:

    secrets_directory = os.getenv(
        "DTQ_SECRETS_DIR"
    )

    if secrets_directory:

        directory = Path(
            secrets_directory
        )

        redis_url_path = (
            directory / "redis_url"
        )

        admin_token_path = (
            directory / "dlq_admin_token"
        )

        redis_url = redis_url_path.read_text(
            encoding="utf-8"
        ).strip()

        admin_token = (
            admin_token_path.read_text(
                encoding="utf-8"
            ).strip()
            if admin_token_path.is_file()
            else None
        )

        return Settings(
            _env_file=None,
            redis_url=redis_url,
            dlq_admin_token=admin_token,
        )

    return Settings()
