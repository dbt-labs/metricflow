"""Helpers shared by the JSON API's routes."""

from __future__ import annotations

import functools
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import msgspec
from starlette.requests import Request
from starlette.responses import Response

logger = logging.getLogger(__name__)

Handler = Callable[[Request], Awaitable[Response]]


class ApiError(Exception):
    """A request error, rendered as a JSON error response by `endpoint`."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message


def endpoint(handler: Handler) -> Handler:
    """Renders `ApiError`s raised by `handler` as JSON error responses."""

    @functools.wraps(handler)
    async def wrapped(request: Request) -> Response:
        try:
            return await handler(request)
        except ApiError as error:
            return json_response({"message": error.message}, status_code=error.status_code)

    return wrapped


def json_response(payload: Any, *, status_code: int = 200) -> Response:
    return Response(
        content=msgspec.json.encode(payload), status_code=status_code, media_type="application/json"
    )
