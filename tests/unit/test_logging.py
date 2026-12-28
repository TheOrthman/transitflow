
import json
import logging

from datetime import datetime, timedelta

import pytest

from src.common.logging import (
    JsonFormatter,
    configure_logging,
    get_logger,
)


@pytest.fixture(autouse=True)
def reset_logging():
    """Isolate logging configuration between tests."""

    logger = logging.getLogger("transitflow")

    original_level = logger.level
    original_propagate = logger.propagate

    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    yield

    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    logger.setLevel(original_level)
    logger.propagate = original_propagate


def read_events(log_path):
    """Read structured events from a JSONL file."""

    return [
        json.loads(line)
        for line in log_path.read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]


def test_json_formatter_produces_valid_json():
    formatter = JsonFormatter()

    record = logging.LogRecord(
        name="transitflow.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Processing %s records",
        args=(100,),
        exc_info=None,
    )

    payload = json.loads(formatter.format(record))

    assert payload["level"] == "INFO"
    assert payload["logger"] == "transitflow.test"
    assert payload["message"] == "Processing 100 records"


def test_timestamp_is_utc():
    formatter = JsonFormatter()

    record = logging.LogRecord(
        name="transitflow.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Timestamp test",
        args=(),
        exc_info=None,
    )

    payload = json.loads(formatter.format(record))

    timestamp = datetime.fromisoformat(
        payload["timestamp"].replace("Z", "+00:00")
    )

    assert payload["timestamp"].endswith("Z")
    assert timestamp.utcoffset() == timedelta(0)


def test_execution_context_is_preserved(tmp_path):
    log_path = tmp_path / "pipeline.jsonl"

    configure_logging(
        log_path=log_path,
        console=False,
    )

    logger = get_logger("pipeline")

    logger.info(
        "Batch completed",
        extra={
            "event": "batch_completed",
            "run_id": "run-001",
            "batch_id": "yellow_taxi_2025_08",
            "stage": "processing",
            "status": "SUCCESS",
            "duration_ms": 1250,
            "difference": 0,
        },
    )

    events = read_events(log_path)

    assert len(events) == 1

    event = events[0]

    assert event["event"] == "batch_completed"
    assert event["run_id"] == "run-001"
    assert event["batch_id"] == "yellow_taxi_2025_08"
    assert event["stage"] == "processing"
    assert event["status"] == "SUCCESS"
    assert event["duration_ms"] == 1250
    assert event["difference"] == 0


def test_log_level_filters_debug_events(tmp_path):
    log_path = tmp_path / "pipeline.jsonl"

    configure_logging(
        level="INFO",
        log_path=log_path,
        console=False,
    )

    logger = get_logger("test")

    logger.debug("Filtered debug event")
    logger.info("Recorded info event")
    logger.warning("Recorded warning event")
    logger.error("Recorded error event")

    events = read_events(log_path)

    assert len(events) == 3

    assert [event["level"] for event in events] == [
        "INFO",
        "WARNING",
        "ERROR",
    ]


def test_reconfiguration_does_not_duplicate_events(tmp_path):
    log_path = tmp_path / "pipeline.jsonl"

    for _ in range(3):
        configure_logging(
            log_path=log_path,
            console=False,
        )

    logger = get_logger("test")

    logger.info("Single event")

    events = read_events(log_path)

    assert len(events) == 1

    root_logger = get_logger()

    assert len(root_logger.handlers) == 1
    assert root_logger.propagate is False


def test_log_rotation(tmp_path):
    log_path = tmp_path / "pipeline.jsonl"

    configure_logging(
        log_path=log_path,
        console=False,
        max_bytes=512,
        backup_count=2,
    )

    logger = get_logger("rotation")

    for index in range(30):
        logger.info(
            "Rotation test event %s %s",
            index,
            "x" * 100,
        )

    assert log_path.exists()

    assert (tmp_path / "pipeline.jsonl.1").exists()
    assert (tmp_path / "pipeline.jsonl.2").exists()

    assert not (tmp_path / "pipeline.jsonl.3").exists()

    for path in tmp_path.glob("pipeline.jsonl*"):
        events = read_events(path)

        assert events
        assert all(
            event["level"] == "INFO"
            for event in events
        )


def test_invalid_log_level_is_rejected(tmp_path):
    with pytest.raises(
        ValueError,
        match="Invalid logging level",
    ):
        configure_logging(
            level="INVALID",
            log_path=tmp_path / "pipeline.jsonl",
            console=False,
        )


def test_invalid_rotation_configuration(tmp_path):
    with pytest.raises(
        ValueError,
        match="Invalid log rotation configuration",
    ):
        configure_logging(
            log_path=tmp_path / "pipeline.jsonl",
            console=False,
            max_bytes=0,
        )

    with pytest.raises(
        ValueError,
        match="Invalid log rotation configuration",
    ):
        configure_logging(
            log_path=tmp_path / "pipeline.jsonl",
            console=False,
            backup_count=0,
        )


def test_unapproved_context_fields_are_excluded(tmp_path):
    log_path = tmp_path / "pipeline.jsonl"

    configure_logging(
        log_path=log_path,
        console=False,
    )

    logger = get_logger("security")

    logger.info(
        "Context allowlist test",
        extra={
            "event": "allowlist_test",
            "run_id": "run-001",
            "access_token": "simulated-token",
            "unexpected_field": "unexpected-value",
        },
    )

    event = read_events(log_path)[0]

    assert event["run_id"] == "run-001"
    assert "access_token" not in event
    assert "unexpected_field" not in event


def test_console_output(tmp_path, capsys):
    configure_logging(
        log_path=tmp_path / "pipeline.jsonl",
        console=True,
    )

    logger = get_logger("console")

    logger.info(
        "Console test",
        extra={"event": "console_test"},
    )

    captured = capsys.readouterr()

    event = json.loads(captured.out.strip())

    assert event["event"] == "console_test"
    assert event["message"] == "Console test"


def test_logger_hierarchy(tmp_path):
    configure_logging(
        level="WARNING",
        log_path=tmp_path / "pipeline.jsonl",
        console=False,
    )

    logger = get_logger("ingestion")

    assert logger.name == "transitflow.ingestion"

    assert logger.getEffectiveLevel() == logging.WARNING

    assert logger.parent is get_logger()


def test_default_event_name(tmp_path):
    log_path = tmp_path / "pipeline.jsonl"

    configure_logging(
        log_path=log_path,
        console=False,
    )

    logger = get_logger("test")

    logger.info("Ordinary log message")

    event = read_events(log_path)[0]

    assert event["event"] == "log_message"
    assert event["message"] == "Ordinary log message"
