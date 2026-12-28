import json
import logging

import pytest

import run_batches as runner

from src.common.logging import configure_logging
from src.common import run_context

from test_run_batches import batch


@pytest.fixture
def lifecycle_log(tmp_path):
    """Capture structured events in an isolated log file."""

    log_path = tmp_path / "lifecycle.jsonl"

    logger = logging.getLogger("transitflow")

    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate

    for handler in original_handlers:
        logger.removeHandler(handler)

    configure_logging(
        log_path=log_path,
        console=False,
    )

    yield log_path

    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    for handler in original_handlers:
        logger.addHandler(handler)

    logger.setLevel(original_level)
    logger.propagate = original_propagate


def read_events(log_path):
    """Read structured JSON events."""

    return [
        json.loads(line)
        for line in log_path.read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]


def read_ledger():
    """Read execution records from the temporary ledger."""

    return [
        json.loads(line)
        for line in run_context.RUN_LEDGER_PATH
        .read_text(encoding="utf-8")
        .splitlines()
        if line.strip()
    ]


def execute_batch(batch):
    """Execute a batch using mocked dependencies."""

    runner.process_batch(None, *batch[:4])


def test_successful_batch_lifecycle(batch, lifecycle_log):
    execute_batch(batch)

    events = read_events(lifecycle_log)

    assert events[0]["event"] == "batch_started"
    assert events[0]["status"] == "STARTED"

    assert events[-1]["event"] == "batch_completed"
    assert events[-1]["status"] == "SUCCESS"


def test_log_context_matches_ledger(batch, lifecycle_log):
    execute_batch(batch)

    events = read_events(lifecycle_log)
    record = read_ledger()[-1]

    for event in events:
        assert event["run_id"] == record["run_id"]
        assert event["batch_id"] == record["batch_id"]
        assert event["dataset"] == record["dataset"]
        assert event["period"] == record["period"]


def test_completion_contains_quality_metrics(
    batch,
    lifecycle_log,
):
    execute_batch(batch)

    completed = read_events(lifecycle_log)[-1]

    assert completed["rows_read"] == 12
    assert completed["valid_records"] == 8
    assert completed["warning_records"] == 2
    assert completed["quarantined_records"] == 2

    assert completed["rows_read"] == (
        completed["valid_records"]
        + completed["warning_records"]
        + completed["quarantined_records"]
    )


def test_existing_batch_lifecycle(batch, lifecycle_log):
    execute_batch(batch)

    batch[2].register_partition.return_value = False

    execute_batch(batch)

    completed = read_events(lifecycle_log)[-1]

    assert completed["event"] == "batch_completed"
    assert completed["status"] == "SUCCESS"
    assert completed["reason"] == "already_processed"

    batch[4].assert_called_once()
    batch[5].assert_called_once()

    assert read_ledger()[-1]["processing_status"] == (
        "SKIPPED_ALREADY_PROCESSED"
    )


def test_s3_disabled_rerun_is_skipped(
    batch,
    lifecycle_log,
):
    execute_batch(batch)

    original_count = len(read_ledger())

    args = list(batch)
    args[1] = None

    execute_batch(args)

    completed = read_events(lifecycle_log)[-1]

    assert completed["event"] == "batch_completed"
    assert completed["status"] == "SKIPPED"
    assert completed["reason"] == (
        "already_processed_s3_disabled"
    )

    assert len(read_ledger()) == original_count

    batch[4].assert_called_once()


def test_noop_rerun_preserves_ledger(
    batch,
    lifecycle_log,
):
    args = list(batch)
    args[3] = None

    execute_batch(args)

    batch[2].register_partition.return_value = False

    execute_batch(args)

    completed = read_events(lifecycle_log)[-1]

    assert completed["event"] == "batch_completed"
    assert completed["status"] == "SKIPPED"
    assert completed["reason"] == "already_processed"

    assert len(read_ledger()) == 1

    batch[4].assert_called_once()
    batch[5].assert_called_once()


def test_failed_batch_lifecycle(batch, lifecycle_log):
    batch[3].reconcile_partition.side_effect = (
        TimeoutError("Simulated Athena timeout")
    )

    with pytest.raises(
        TimeoutError,
        match="Simulated Athena timeout",
    ):
        execute_batch(batch)

    events = read_events(lifecycle_log)
    failed = events[-1]
    record = read_ledger()[-1]

    assert failed["event"] == "batch_failed"
    assert failed["level"] == "ERROR"
    assert failed["status"] == "FAILED"
    assert failed["error_type"] == "TimeoutError"

    assert failed["run_id"] == record["run_id"]
    assert record["status"] == "FAILED"

    assert not any(
        event["event"] == "batch_completed"
        for event in events
    )

    assert "Simulated Athena timeout" not in (
        failed["message"]
    )


def test_repeated_executions_have_unique_run_ids(
    batch,
    lifecycle_log,
):
    execute_batch(batch)
    execute_batch(batch)

    started = [
        event
        for event in read_events(lifecycle_log)
        if event["event"] == "batch_started"
    ]

    assert len(started) == 2

    assert started[0]["run_id"] != started[1]["run_id"]

    assert started[0]["batch_id"] == (
        started[1]["batch_id"]
    )

    records = read_ledger()

    assert started[0]["run_id"] == records[0]["run_id"]
    assert started[1]["run_id"] == records[1]["run_id"]

