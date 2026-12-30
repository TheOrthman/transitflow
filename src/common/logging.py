
from __future__ import annotations

import json
import logging
import sys

from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path


LOGGER_NAMESPACE = "transitflow"

DEFAULT_LOG_PATH = Path("data/logs/pipeline.jsonl")

DEFAULT_LOG_LEVEL = "INFO"

DEFAULT_MAX_BYTES = 5 * 1024 * 1024

DEFAULT_BACKUP_COUNT = 3


CONTEXT_FIELDS = (
    "run_id",
    "batch_id",
    "dataset",
    "period",
    "stage",
    "status",
    "reason",
    "duration_ms",
    "stage_duration_ms",
    "rows_per_second",
    "rows_read",
    "valid_records",
    "warning_records",
    "quarantined_records",
    "expected_records",
    "actual_records",
    "difference",
    "query_execution_id",
    "error_type",
    "failure_category",
    "failure_stage",
    "retryable",
    "recommended_action",
)


class JsonFormatter(logging.Formatter):
    """Convert Python log records into structured JSON events."""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(
            record.created,
            tz=timezone.utc,
        )

        payload = {
            "timestamp": timestamp.isoformat(
                timespec="milliseconds"
            ).replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "event": getattr(record, "event", "log_message"),
            "message": record.getMessage(),
        }

        for field in CONTEXT_FIELDS:
            value = getattr(record, field, None)

            if value is not None:
                payload[field] = value

        return json.dumps(
            payload,
            ensure_ascii=False,
            default=str,
            allow_nan=False,
        )


def configure_logging(
    level: str = DEFAULT_LOG_LEVEL,
    log_path: str | Path = DEFAULT_LOG_PATH,
    console: bool = True,
    max_bytes: int = DEFAULT_MAX_BYTES,
    backup_count: int = DEFAULT_BACKUP_COUNT,
) -> logging.Logger:
    """Configure centralized TransitFlow logging."""

    numeric_level = getattr(logging, level.upper(), None)

    if not isinstance(numeric_level, int):
        raise ValueError(f"Invalid logging level: {level}")

    if max_bytes <= 0 or backup_count < 1:
        raise ValueError("Invalid log rotation configuration")

    log_path = Path(log_path)

    log_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    logger = logging.getLogger(LOGGER_NAMESPACE)

    formatter = JsonFormatter()

    file_handler = RotatingFileHandler(
        filename=log_path,
        maxBytes=max_bytes,
        backupCount=backup_count,
        encoding="utf-8",
    )

    file_handler.setLevel(numeric_level)
    file_handler.setFormatter(formatter)

    # Remove previous handlers to prevent duplicate events.
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    logger.setLevel(numeric_level)
    logger.propagate = False

    logger.addHandler(file_handler)

    if console:
        console_handler = logging.StreamHandler(sys.stdout)

        console_handler.setLevel(numeric_level)
        console_handler.setFormatter(formatter)

        logger.addHandler(console_handler)

    return logger


def get_logger(name: str | None = None) -> logging.Logger:
    """Return a logger within the TransitFlow namespace."""

    if not name:
        return logging.getLogger(LOGGER_NAMESPACE)

    return logging.getLogger(
        f"{LOGGER_NAMESPACE}.{name}"
    )
