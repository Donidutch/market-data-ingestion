from __future__ import annotations

import hmac
import logging
from typing import TYPE_CHECKING

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse, Response

if TYPE_CHECKING:
    from starlette.middleware.base import RequestResponseEndpoint
    from starlette.requests import Request

logger = logging.getLogger(__name__)

# Routes where the API key is NOT enforced (public)
_PUBLIC_PATHS = frozenset({"/health", "/docs", "/openapi.json", "/redoc"})


class APIKeyAuthMiddleware(BaseHTTPMiddleware):
    """Timing-safe API key authentication middleware.

    Applied only to non-public paths. The key is compared using
    ``hmac.compare_digest()`` to prevent timing attacks.

    If ``api_key`` is ``None``, authentication is disabled (dev mode).
    """

    def __init__(self, app: object, *, api_key: str | None) -> None:
        super().__init__(app)  # type: ignore[arg-type]
        self._api_key = api_key

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        if self._api_key is None:
            return await call_next(request)

        if request.url.path in _PUBLIC_PATHS:
            return await call_next(request)

        provided_key = (
            request.headers.get("X-API-Key")
            or request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
            # Query-param fallback so the browser dashboard's EventSource (which
            # cannot set request headers) can authenticate via /path?api_key=...
            or request.query_params.get("api_key", "")
        )

        if not provided_key or not hmac.compare_digest(
            provided_key.encode("utf-8"),
            self._api_key.encode("utf-8"),
        ):
            logger.warning(
                "Unauthorized request to %s from %s",
                request.url.path,
                request.client.host if request.client else "unknown",
            )
            return JSONResponse(
                status_code=401,
                content={"detail": "Invalid or missing API key"},
            )

        return await call_next(request)
