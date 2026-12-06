"""Structured JSON logging and CloudWatch Embedded Metric Format helpers."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any, Mapping

_STANDARD_RECORD_KEYS = {
    "args",
    "asctime",
    "created",
    "exc_info",
    "exc_text",
    "filename",
    "funcName",
    "levelname",
    "levelno",
    "lineno",
    "module",
    "msecs",
    "message",
    "msg",
    "name",
    "pathname",
    "process",
    "processName",
    "relativeCreated",
    "stack_info",
    "thread",
    "threadName",
    "taskName",
}

_DURATION_METRICS = {"DurationMs", "ProcessingDurationMs"}


class JsonFormatter(logging.Formatter):
    """Format log records as one JSON object per line."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat().replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        for key, value in record.__dict__.items():
            if key not in _STANDARD_RECORD_KEYS and not key.startswith("_"):
                payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str, separators=(",", ":"), ensure_ascii=False)


def configure_logging(level: str = "INFO") -> None:
    """Attach exactly one JSON handler to the root logger."""

    root = logging.getLogger()
    root.setLevel(level.upper())

    for handler in list(root.handlers):
        if getattr(handler, "_ecommerce_pipeline_handler", False):
            root.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    handler._ecommerce_pipeline_handler = True  # type: ignore[attr-defined]
    root.addHandler(handler)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def log_event(
    logger: logging.Logger,
    level: int,
    message: str,
    **fields: Any,
) -> None:
    """Emit a structured log event with non-sensitive fields."""

    logger.log(level, message, extra={"fields": fields})


def emit_metrics(
    metrics: Mapping[str, float],
    dimensions: Mapping[str, str],
    namespace: str = "EcommercePipeline",
) -> None:
    """Emit CloudWatch Embedded Metric Format metrics to stdout.

    EMF metrics are extracted by CloudWatch Logs. Do not include record
    payloads, reviewer data, or credentials in dimensions or metric fields.
    """

    if not metrics:
        return

    metric_definitions = []
    for name in metrics:
        unit = "Milliseconds" if name in _DURATION_METRICS else "Count"
        metric_definitions.append({"Name": name, "Unit": unit})

    payload: dict[str, Any] = {
        "_aws": {
            "Timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": namespace,
                    "Dimensions": [list(dimensions.keys())],
                    "Metrics": metric_definitions,
                }
            ],
        }
    }
    payload.update(dimensions)
    payload.update({key: float(value) for key, value in metrics.items()})

    print(json.dumps(payload, separators=(",", ":")), flush=True)
