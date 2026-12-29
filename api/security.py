from typing import Final

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send


MAX_REQUEST_BODY_BYTES: Final[int] = 64 * 1024

BODY_METHODS: Final[frozenset[str]] = frozenset(
    {
        "POST",
        "PUT",
        "PATCH",
    }
)


class SecurityMiddleware:

    def __init__(
        self,
        app: ASGIApp,
        max_body_bytes: int = MAX_REQUEST_BODY_BYTES,
    ):

        if max_body_bytes <= 0:

            raise ValueError(
                "Maximum request body size must be positive."
            )

        self.app = app

        self.max_body_bytes = max_body_bytes

    async def __call__(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:

        # Do not interfere with lifespan
        # or WebSocket events.

        if scope["type"] != "http":

            await self.app(
                scope,
                receive,
                send,
            )

            return

        async def secure_send(
            message: Message,
        ) -> None:

            if message["type"] == "http.response.start":

                headers = MutableHeaders(
                    scope=message
                )

                headers["X-Content-Type-Options"] = (
                    "nosniff"
                )

                headers["X-Frame-Options"] = (
                    "DENY"
                )

                headers["Referrer-Policy"] = (
                    "no-referrer"
                )

                headers["Content-Security-Policy"] = (
                    "frame-ancestors 'none'"
                )

                headers["Cache-Control"] = (
                    "no-store"
                )

            await send(message)

        if scope["method"] not in BODY_METHODS:

            await self.app(
                scope,
                receive,
                secure_send,
            )

            return

        headers = Headers(
            scope=scope
        )

        content_length = headers.get(
            "content-length"
        )

        # Fast rejection using Content-Length.

        if content_length is not None:

            try:

                if (
                    not content_length.isascii()
                    or not content_length.isdecimal()
                ):

                    raise ValueError

                declared_size = int(
                    content_length
                )

            except ValueError:

                response = JSONResponse(
                    status_code=400,
                    content={
                        "detail": "Invalid Content-Length."
                    },
                )

                await response(
                    scope,
                    receive,
                    secure_send,
                )

                return

            if declared_size > self.max_body_bytes:

                response = self._payload_too_large()

                await response(
                    scope,
                    receive,
                    secure_send,
                )

                return

        # Independently measure the actual request body.
        #
        # This also handles requests without a
        # Content-Length header.

        body = bytearray()

        while True:

            message = await receive()

            if message["type"] == "http.disconnect":

                return

            chunk = message.get(
                "body",
                b"",
            )

            if (
                len(body) + len(chunk)
                > self.max_body_bytes
            ):

                response = self._payload_too_large()

                await response(
                    scope,
                    receive,
                    secure_send,
                )

                return

            body.extend(chunk)

            if not message.get(
                "more_body",
                False,
            ):

                break

        request_body = bytes(body)

        body_delivered = False

        # Replay the validated body to FastAPI.

        async def replay_receive() -> Message:

            nonlocal body_delivered

            if not body_delivered:

                body_delivered = True

                return {
                    "type": "http.request",
                    "body": request_body,
                    "more_body": False,
                }

            return await receive()

        await self.app(
            scope,
            replay_receive,
            secure_send,
        )

    def _payload_too_large(self) -> JSONResponse:

        return JSONResponse(
            status_code=413,
            content={
                "detail": "Request body exceeds the maximum allowed size."
            },
        )