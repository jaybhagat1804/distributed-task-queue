import pytest

from common.config import get_settings


TEST_REDIS_URL = (
    "redis://dtq:test-password@redis:6379/0"
)

TEST_ADMIN_TOKEN = (
    "test-deployment-admin-token"
)


@pytest.fixture(autouse=True)
def clear_settings_cache():

    get_settings.cache_clear()

    try:

        yield

    finally:

        get_settings.cache_clear()


# ============================================================
# Tests 1-2: Load credentials from mounted secret files
# ============================================================


@pytest.mark.parametrize(
    "include_admin_token",
    [True, False],
)
def test_load_deployment_secrets(
    monkeypatch,
    tmp_path,
    include_admin_token,
):

    monkeypatch.setenv(
        "DTQ_SECRETS_DIR",
        str(tmp_path),
    )

    # Deliberately conflicting environment values.

    monkeypatch.setenv(
        "DTQ_REDIS_URL",
        "redis://127.0.0.1:1/0",
    )

    monkeypatch.setenv(
        "DTQ_DLQ_ADMIN_TOKEN",
        "incorrect-environment-token",
    )

    redis_url_file = (
        tmp_path / "redis_url"
    )

    redis_url_file.write_text(
        TEST_REDIS_URL + "\n",
        encoding="utf-8",
    )

    if include_admin_token:

        admin_token_file = (
            tmp_path / "dlq_admin_token"
        )

        admin_token_file.write_text(
            TEST_ADMIN_TOKEN + "\n",
            encoding="utf-8",
        )

    settings = get_settings()

    assert str(
        settings.redis_url
    ) == TEST_REDIS_URL

    if include_admin_token:

        assert settings.dlq_admin_token is not None

        assert (
            settings.dlq_admin_token.get_secret_value()
            == TEST_ADMIN_TOKEN
        )

    else:

        assert settings.dlq_admin_token is None


# ============================================================
# Test 3: Missing deployment credentials must fail closed
# ============================================================


def test_missing_redis_secret_fails_startup(
    monkeypatch,
    tmp_path,
):

    monkeypatch.setenv(
        "DTQ_SECRETS_DIR",
        str(tmp_path),
    )

    monkeypatch.setenv(
        "DTQ_REDIS_URL",
        "redis://127.0.0.1:6379/0",
    )

    with pytest.raises(
        FileNotFoundError,
    ):

        get_settings()