"""Verify deterministic classifications and fail-fast pipeline integration."""

from pathlib import Path
import ssl
from urllib.error import HTTPError, URLError
from unittest.mock import Mock

import pytest
from botocore.exceptions import (
    ClientError, EndpointConnectionError, NoCredentialsError,
    UnauthorizedSSOTokenError,
)

import run_batches as runner
from src.common.failure_classification import (
    SourceUnavailableError, ReconciliationMismatchError, classify_failure,
)
from src.reconciliation.athena_reconciler import (
    AthenaQueryError, AthenaQueryTimeoutError,
)
from test_run_batches import batch
from test_batch_lifecycle import lifecycle_log, read_events, read_ledger, execute_batch
from test_stage_instrumentation import only, names


def aws_error(code, status=400):
    return ClientError(
        {"Error": {"Code": code, "Message": "private service detail"},
         "ResponseMetadata": {"HTTPStatusCode": status}},
        "TestOperation",
    )


@pytest.mark.parametrize(
    "error,stage,category,retryable",
    [
        (aws_error("ExpiredToken", 403), "publication", "AUTHENTICATION_ERROR", False),
        (aws_error("InvalidClientTokenId"), "initialization", "AUTHENTICATION_ERROR", False),
        (aws_error("AccessDenied", 403), "catalog", "PERMISSION_ERROR", False),
        (aws_error("ThrottlingException"), "catalog", "SERVICE_THROTTLED", True),
        (aws_error("SlowDown", 503), "publication", "SERVICE_THROTTLED", True),
        (aws_error("InternalServerException", 500), "reconciliation", "SERVICE_ERROR", True),
        (aws_error("UnrecognizedCode", 503), "publication", "SERVICE_ERROR", True),
        (aws_error("UnknownCode", 429), "publication", "SERVICE_THROTTLED", True),
        (aws_error("UnknownCode", 400), "publication", "PUBLICATION_ERROR", False),
        (NoCredentialsError(), "initialization", "AUTHENTICATION_ERROR", False),
        (UnauthorizedSSOTokenError(), "publication", "AUTHENTICATION_ERROR", False),
        (EndpointConnectionError(endpoint_url="https://example.invalid"), "publication",
         "NETWORK_ERROR", True),
        (ConnectionResetError("private detail"), "publication", "NETWORK_ERROR", True),
        (URLError(TimeoutError()), "source", "NETWORK_ERROR", True),
        (URLError(ssl.SSLError("bad certificate")), "source", "TLS_ERROR", False),
        (HTTPError("https://example.invalid", 404, "Not found", {}, None), "source",
         "SOURCE_UNAVAILABLE", False),
        (PermissionError("private path"), "checksum", "PERMISSION_ERROR", False),
        (FileNotFoundError("private path"), "checksum", "SOURCE_UNAVAILABLE", False),
        (SourceUnavailableError("no file"), "source", "SOURCE_UNAVAILABLE", False),
        (ValueError("Missing required columns: fare_amount"), "processing", "SCHEMA_ERROR", False),
        (ValueError("bad arithmetic"), "processing", "PROCESSING_ERROR", False),
        (ValueError("Missing required columns in response"), "catalog", "CATALOG_ERROR", False),
        (ReconciliationMismatchError("count mismatch"), "reconciliation",
         "RECONCILIATION_MISMATCH", False),
        (AthenaQueryTimeoutError("query deadline"), "reconciliation",
         "RECONCILIATION_TIMEOUT", False),
        (AthenaQueryError("query failed"), "reconciliation", "RECONCILIATION_ERROR", False),
        (TimeoutError("query timeout"), "reconciliation", "RECONCILIATION_TIMEOUT", False),
        (TimeoutError("Spark operation timeout"), "processing", "OPERATION_TIMEOUT", False),
        (OSError("broken disk"), "checksum", "CHECKSUM_ERROR", False),
        (RuntimeError("bad ledger"), "idempotency", "LEDGER_ERROR", False),
        (RuntimeError("failed Spark startup"), "initialization", "INITIALIZATION_ERROR", False),
        (RuntimeError("stop failed"), "cleanup", "CLEANUP_ERROR", False),
        (RuntimeError("unrecognized problem"), "execution", "UNKNOWN_ERROR", False),
    ],
)
def test_failure_categories(error, stage, category, retryable):
    result = classify_failure(error, stage)
    assert result.failure_category == category
    assert result.failure_stage == stage
    assert result.retryable is retryable
    assert result.recommended_action
    assert "private" not in result.recommended_action


def test_spark_structured_condition_without_message_parsing():
    class StructuredSparkError(Exception):
        __module__ = "pyspark.errors.exceptions.captured"

        def getCondition(self):
            return "UNRESOLVED_COLUMN.WITH_SUGGESTION"

    result = classify_failure(StructuredSparkError(), "processing")
    assert result.failure_category == "SCHEMA_ERROR"
    assert result.retryable is False


def test_spark_condition_lookup_failure_does_not_mask_error():
    class StructuredSparkError(Exception):
        __module__ = "pyspark.errors.exceptions.captured"

        def getCondition(self):
            raise RuntimeError("unavailable")

    result = classify_failure(StructuredSparkError(), "processing")
    assert result.failure_category == "PROCESSING_ERROR"


@pytest.mark.parametrize(
    "dependency,error,stage,category,retryable",
    [
        (4, ValueError("Missing required columns: tip_amount"), "processing", "SCHEMA_ERROR", False),
        (5, aws_error("AccessDenied", 403), "publication", "PERMISSION_ERROR", False),
        (2, aws_error("ThrottlingException"), "catalog", "SERVICE_THROTTLED", True),
        (3, AthenaQueryTimeoutError("private query detail"), "reconciliation",
         "RECONCILIATION_TIMEOUT", False),
    ],
)
def test_batch_log_and_ledger_match(batch, lifecycle_log, dependency, error, stage, category, retryable):
    operation = batch[dependency]
    if dependency == 2:
        operation = operation.register_partition
    if dependency == 3:
        operation = operation.reconcile_partition
    operation.side_effect = error

    with pytest.raises(type(error)) as raised:
        execute_batch(batch)
    assert raised.value is error
    operation.assert_called_once()  # No automatic retries.

    events = read_events(lifecycle_log)
    failed = only(events, "batch_failed")
    ledger = read_ledger()[-1]
    for item in (failed, ledger):
        assert item["failure_category"] == category
        assert item["failure_stage"] == stage
        assert item["retryable"] is retryable
        assert item["recommended_action"]
    assert failed["stage"] == stage
    assert failed["error_type"] == type(error).__name__
    assert failed["duration_ms"] >= 0
    assert ledger["status"] == "FAILED"
    assert ledger["error_message"] == str(error)
    assert "private service detail" not in str(events)
    assert "private query detail" not in str(events)
    assert "batch_completed" not in names(events)
    if dependency == 3:
        assert only(events, "reconciliation_failed")["failure_category"] == category


def test_source_failure_uses_typed_error(batch, lifecycle_log, monkeypatch):
    Path(batch[0].input_path).unlink()
    download = Mock(return_value=False)
    monkeypatch.setattr(runner, "download_tlc_file", download)
    with pytest.raises(SourceUnavailableError, match="Failed to download"):
        execute_batch(batch)
    failure = only(read_events(lifecycle_log), "batch_failed")
    assert failure["failure_category"] == "SOURCE_UNAVAILABLE"
    assert failure["retryable"] is False
    download.assert_called_once()
    batch[4].assert_not_called()


def test_mismatch_events_and_ledger_preserve_classification(batch, lifecycle_log):
    batch[3].reconcile_partition.return_value.update(
        reconciliation_status="MISMATCH", athena_records=9, difference=-1
    )
    with pytest.raises(ReconciliationMismatchError, match="MISMATCH"):
        execute_batch(batch)
    events = read_events(lifecycle_log)
    result = only(events, "reconciliation_completed")
    failed = only(events, "batch_failed")
    record = read_ledger()[-1]
    for item in (result, failed, record):
        assert item["failure_category"] == "RECONCILIATION_MISMATCH"
        assert item["retryable"] is False
    assert result["status"] == "MISMATCH"
    assert "reconciliation_failed" not in names(events)
    assert record["reconciliation_status"] == "MISMATCH"
    assert record["difference"] == -1


def test_success_has_no_failure_metadata(batch, lifecycle_log):
    execute_batch(batch)
    for item in (*read_events(lifecycle_log), read_ledger()[-1]):
        assert "failure_category" not in item
        assert "retryable" not in item
        assert "recommended_action" not in item


def test_pipeline_failure_preserves_failed_batch_stage(batch, lifecycle_log, monkeypatch):
    error = aws_error("AccessDenied", 403)
    batch[5].side_effect = error
    spark = Mock()
    session = Mock()
    session.builder.appName.return_value.getOrCreate.return_value = spark
    monkeypatch.setattr(runner, "configure_logging", Mock())
    monkeypatch.setattr(runner, "import_module", Mock(return_value=Mock(SparkSession=session)))
    monkeypatch.setattr(runner, "BATCHES", [batch[0]])
    monkeypatch.setattr(runner, "build_s3_storage", Mock(return_value=batch[1]))
    monkeypatch.setattr(runner, "build_glue_catalog", Mock(return_value=batch[2]))
    monkeypatch.setattr(runner, "build_athena_reconciler", Mock(return_value=batch[3]))
    with pytest.raises(ClientError) as raised:
        runner.main()
    assert raised.value is error
    events = read_events(lifecycle_log)
    terminal = only(events, "pipeline_failed")
    assert terminal["stage"] == "execution"
    assert terminal["failure_stage"] == "publication"
    assert terminal["failure_category"] == "PERMISSION_ERROR"
    assert terminal["retryable"] is False
    spark.stop.assert_called_once()
    batch[5].assert_called_once()


def test_pipeline_initialization_failure_is_classified(lifecycle_log, monkeypatch):
    monkeypatch.setattr(runner, "configure_logging", Mock())
    monkeypatch.setattr(
        runner, "build_s3_storage", Mock(side_effect=NoCredentialsError())
    )
    with pytest.raises(NoCredentialsError):
        runner.main()
    failed = only(read_events(lifecycle_log), "pipeline_failed")
    assert failed["failure_category"] == "AUTHENTICATION_ERROR"
    assert failed["failure_stage"] == "initialization"
    assert failed["retryable"] is False


def test_failure_ledger_error_does_not_mask_original_failure(batch, lifecycle_log, monkeypatch):
    original = RuntimeError("original processing error")
    batch[4].side_effect = original
    monkeypatch.setattr(
        runner, "write_run_record", Mock(side_effect=PermissionError("ledger unavailable"))
    )
    with pytest.raises(RuntimeError, match="original processing error") as raised:
        execute_batch(batch)
    assert raised.value is original
    events = read_events(lifecycle_log)
    ledger_failed = only(events, "failure_ledger_write_failed")
    assert ledger_failed["failure_category"] == "PERMISSION_ERROR"
    assert ledger_failed["failure_stage"] == "completion"
    assert events[-1]["event"] == "batch_failed"
    assert events[-1]["failure_category"] == "PROCESSING_ERROR"
    assert events[-1]["failure_stage"] == "processing"



def test_cleanup_failure_does_not_mask_primary_failure(lifecycle_log, monkeypatch):
    original = RuntimeError("original execution failure")
    spark = Mock()
    spark.stop.side_effect = RuntimeError("secondary cleanup failure")
    session = Mock()
    session.builder.appName.return_value.getOrCreate.return_value = spark
    monkeypatch.setattr(runner, "configure_logging", Mock())
    monkeypatch.setattr(runner, "import_module", Mock(return_value=Mock(SparkSession=session)))
    monkeypatch.setattr(runner, "build_s3_storage", Mock(return_value=None))
    monkeypatch.setattr(runner, "build_glue_catalog", Mock(return_value=None))
    monkeypatch.setattr(runner, "build_athena_reconciler", Mock(return_value=None))
    monkeypatch.setattr(runner, "process_batch", Mock(side_effect=original))
    with pytest.raises(RuntimeError, match="original execution failure") as raised:
        runner.main()
    assert raised.value is original
    events = read_events(lifecycle_log)
    assert only(events, "pipeline_cleanup_failed")["failure_category"] == "CLEANUP_ERROR"
    assert events[-1]["event"] == "pipeline_failed"
    assert events[-1]["failure_stage"] == "execution"
    spark.stop.assert_called_once()
