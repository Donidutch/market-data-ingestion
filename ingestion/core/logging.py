from __future__ import annotations

import logging
import sys
import time
import uuid
from contextvars import ContextVar
from typing import TYPE_CHECKING, Literal, cast

import structlog
from starlette.middleware.base import BaseHTTPMiddleware
from structlog.typing import Processor

if TYPE_CHECKING:
    from starlette.middleware.base import RequestResponseEndpoint
    from starlette.requests import Request
    from starlette.responses import Response
    from structlog.typing import EventDict, Processor

LogStyle = Literal["console", "json", "logfmt", "loguru"]

_REQUEST_ID_CONTEXT: ContextVar[str | None] = ContextVar("request_id", default=None)
_LOG_LEVELS: dict[str, int] = {
    "critical": logging.CRITICAL,
    "error": logging.ERROR,
    "warning": logging.WARNING,
    "info": logging.INFO,
    "debug": logging.DEBUG,
}


def _add_request_context(
    _: logging.Logger,
    __: str,
    event_dict: EventDict,
) -> EventDict:
    request_id = _REQUEST_ID_CONTEXT.get()
    if request_id is not None:
        event_dict.setdefault("request_id", request_id)
    return event_dict


def _rename_event_key(
    _: logging.Logger,
    __: str,
    event_dict: EventDict,
) -> EventDict:
    event = event_dict.pop("event", None)
    if event is not None:
        event_dict.setdefault("message", event)
    return event_dict


def _shared_processors() -> list[Processor]:
    return [
        structlog.contextvars.merge_contextvars,
        _add_request_context,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
    ]


def _renderer(style: LogStyle) -> Processor:
    if style == "json":
        return structlog.processors.JSONRenderer()
    if style == "logfmt":
        return structlog.processors.KeyValueRenderer(
            key_order=[
                "timestamp",
                "level",
                "logger",
                "message",
                "service",
                "request_id",
                "method",
                "path",
                "status_code",
                "duration_ms",
            ],
            sort_keys=False,
        )
    return structlog.dev.ConsoleRenderer(colors=style != "loguru")


def _configure_stdlib(level: str, style: LogStyle, service: str) -> None:
    pre_chain: list[Processor] = [*_shared_processors(), structlog.stdlib.ExtraAdder()]
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=pre_chain,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            _rename_event_key,
            _renderer(style),
        ],
    )
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.setLevel(_LOG_LEVELS[level])
    root_logger.addHandler(handler)

    structlog.configure(
        processors=[
            *_shared_processors(),
            structlog.stdlib.ExtraAdder(),
            structlog.processors.EventRenamer("message"),
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    get_logger(__name__).info(
        "configured logging",
        service=service,
        style=style,
        level=level,
    )


def _configure_loguru(level: str, service: str) -> bool:
    try:
        from loguru import logger as loguru_logger
    except ImportError:
        return False

    class _InterceptHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            request_id = _REQUEST_ID_CONTEXT.get()
            depth = 6
            bound_logger = loguru_logger.bind(
                logger=record.name,
                request_id=request_id,
                service=service,
            )
            bound_logger.opt(exception=record.exc_info, depth=depth).log(
                record.levelname,
                record.getMessage(),
            )

    loguru_logger.remove()
    loguru_logger.add(
        sys.stdout,
        level=level.upper(),
        colorize=True,
        backtrace=False,
        diagnose=False,
        enqueue=False,
        format=(
            "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{extra[service]}</cyan> | "
            "<magenta>{extra[logger]}</magenta> | "
            "req=<yellow>{extra[request_id]}</yellow> | "
            "<level>{message}</level>"
        ),
    )

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.setLevel(_LOG_LEVELS[level])
    root_logger.addHandler(_InterceptHandler())

    structlog.configure(
        processors=[
            *_shared_processors(),
            structlog.stdlib.ExtraAdder(),
            structlog.processors.EventRenamer("message"),
            structlog.processors.CallsiteParameterAdder(
                {
                    structlog.processors.CallsiteParameter.MODULE,
                    structlog.processors.CallsiteParameter.FUNC_NAME,
                }
            ),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    get_logger(__name__).info(
        "configured logging",
        service=service,
        style="loguru",
        level=level,
    )
    return True


def configure_logging(
    *,
    level: str = "info",
    style: LogStyle = "console",
    service: str = "ingestion-api",
) -> None:
    """Configure process-wide structured logging.

    Supported styles are:

    - ``console``: human-readable console renderer for local development
    - ``json``: newline-delimited JSON for aggregators and SIEM pipelines
    - ``logfmt``: key=value output for grep and simple log processing
    - ``loguru``: colorful Loguru output when optional dependency is installed
    """

    normalized_level = level.lower()
    normalized_style = cast("LogStyle", style.lower())

    if normalized_level not in _LOG_LEVELS:
        allowed_levels = ", ".join(sorted(_LOG_LEVELS))
        raise ValueError(f"Unsupported log level '{level}'. Expected one of: {allowed_levels}")

    if normalized_style not in {"console", "json", "logfmt", "loguru"}:
        raise ValueError(
            f"Unsupported log style '{style}'. Expected one of: console, json, logfmt, loguru"
        )

    if normalized_style == "loguru" and _configure_loguru(normalized_level, service):
        return

    fallback_style: LogStyle = "console" if normalized_style == "loguru" else normalized_style
    _configure_stdlib(normalized_level, fallback_style, service)


def bind_request_context(request_id: str) -> None:
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(request_id=request_id)
    _REQUEST_ID_CONTEXT.set(request_id)


def clear_request_context() -> None:
    structlog.contextvars.clear_contextvars()
    _REQUEST_ID_CONTEXT.set(None)


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    logger_name = name or "ingestion"
    return structlog.stdlib.get_logger(logger_name)


class StructlogMiddleware(BaseHTTPMiddleware):
    """Emit structured access logs and attach a request ID header.

    Each request gets a UUID4 request ID that is stored on request state,
    injected into the log context, and returned as ``X-Request-Id``.
    The middleware logs both successful responses and unhandled exceptions.
    """

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        request_id = str(uuid.uuid4())
        start = time.perf_counter()
        request.state.request_id = request_id
        bind_request_context(request_id)

        access_logger = get_logger("ingestion.api.access")
        client_host = request.client.host if request.client else "unknown"

        try:
            response: Response = await call_next(request)
        except Exception:
            duration_ms = round((time.perf_counter() - start) * 1000, 2)
            access_logger.exception(
                "request failed",
                method=request.method,
                path=request.url.path,
                query=str(request.url.query),
                client_ip=client_host,
                duration_ms=duration_ms,
                status_code=500,
            )
            clear_request_context()
            raise

        duration_ms = round((time.perf_counter() - start) * 1000, 2)
        response.headers["X-Request-Id"] = request_id
        access_logger.info(
            "request completed",
            method=request.method,
            path=request.url.path,
            query=str(request.url.query),
            client_ip=client_host,
            status_code=response.status_code,
            duration_ms=duration_ms,
        )
        clear_request_context()
        return response


def get_structlogger() -> structlog.stdlib.BoundLogger:
    return get_logger(__name__)
