"""structlog JSON logging to stdout."""

import logging
import sys

import structlog
from structlog.contextvars import bind_contextvars, bound_contextvars, clear_contextvars

_service: str | None = None


def configure_logging(service: str) -> None:
    global _service
    _service = service
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=False,
    )
    clear_contextvars()
    bind_contextvars(service=service)


def bind_context(**kw: object) -> None:
    bind_contextvars(**kw)


def bound_context(**kw: object):
    """Context manager: bind log context for the block, then restore the previous values."""
    return bound_contextvars(**kw)


def clear_context() -> None:
    """Drop bound context but keep the global `service` field."""
    clear_contextvars()
    if _service is not None:
        bind_contextvars(service=_service)
