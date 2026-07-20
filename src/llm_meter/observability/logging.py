"""structlog: JSON to stdout, one event per line.

JSON and not pretty-printed because these lines are meant to be read by `docker compose logs`
piped to jq, not by eyeballing a terminal. There is no Loki in this stack on purpose: stdout
plus the compose log aggregator answers the same question without a container that would need
its own paragraph to justify.

A `trace_id` / `span_id` slot is left in the event dict from the start, so that when
OpenTelemetry arrives every log line already threads to a trace without a reformat.
"""

import logging
import sys

import structlog

__all__ = ["configure_logging", "get_logger"]


def configure_logging(*, level: str = "INFO", json_output: bool = True) -> None:
    """Configure structlog and route stdlib logging through it.

    Called once at startup. `json_output=False` gives a human-readable console renderer for
    local runs; production stays JSON.
    """
    renderer: structlog.types.Processor = (
        structlog.processors.JSONRenderer()
        if json_output
        else structlog.dev.ConsoleRenderer(colors=True)
    )

    shared: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    structlog.configure(
        processors=[*shared, renderer],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelNamesMapping().get(level.upper(), logging.INFO)
        ),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    logger: structlog.stdlib.BoundLogger = structlog.get_logger(name)
    return logger
