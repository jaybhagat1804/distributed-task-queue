import hashlib
import os
import secrets

from pathlib import Path
from typing import Final


PROJECT_ROOT: Final[Path] = (
    Path(__file__).resolve().parents[1]
)

SECRETS_DIR: Final[Path] = (
    PROJECT_ROOT / ".deploy-secrets"
)

REDIS_USERNAME: Final[str] = "dtq"


def write_secret(
    filename: str,
    content: str,
) -> None:

    path = SECRETS_DIR / filename

    with path.open(
        "x",
        encoding="utf-8",
    ) as file:

        file.write(content + "\n")

    path.chmod(0o444)


def main() -> None:

    if SECRETS_DIR.exists():

        raise SystemExit(
            "Deployment secrets already exist. "
            "Refusing to overwrite existing credentials."
        )

    previous_umask = os.umask(0o077)

    try:

        SECRETS_DIR.mkdir(
            mode=0o700,
            parents=False,
            exist_ok=False,
        )

        redis_password = secrets.token_hex(
            32
        )

        admin_token = secrets.token_hex(
            32
        )

        password_hash = hashlib.sha256(
            redis_password.encode("utf-8")
        ).hexdigest()

        redis_url = (
            f"redis://{REDIS_USERNAME}:"
            f"{redis_password}@redis:6379/0"
        )

        acl_rules = (
            "user default reset off\n"
            f"user {REDIS_USERNAME} reset on "
            f"#{password_hash} "
            "~dtq:* "
            "+@read "
            "+@write "
            "+@connection "
            "+@scripting "
            "+@transaction "
            "+time "
            "-flushall "
            "-flushdb "
            "-swapdb "
            "-migrate "
            "-script|flush"
        )

        write_secret(
            "redis_password",
            redis_password,
        )

        write_secret(
            "redis_url",
            redis_url,
        )

        write_secret(
            "redis_acl",
            acl_rules,
        )

        write_secret(
            "dlq_admin_token",
            admin_token,
        )

    finally:

        os.umask(
            previous_umask
        )

    print(
        "Deployment secrets generated successfully."
    )

    print(
        f"Secrets directory: {SECRETS_DIR}"
    )

    print(
        "Credential values have not been displayed."
    )


if __name__ == "__main__":

    main()