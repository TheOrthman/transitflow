"""Verify operational events without running Spark or contacting AWS."""

from pathlib import Path
from unittest.mock import Mock

import pytest

import run_batches as runner
from test_run_batches import batch
from test_batch_lifecycle import lifecycle_log, read_events, read_ledger, execute_batch


def names(events):
    return [event["event"] for event in events]


def only(events, name):
    matching = [event for event in events if event["event"] == name]
    assert len(matching) == 1, (name, matching)
    return matching[0]


def last_run(log_path):
    events = read_events(log_path)
    run_id = events[-1]["run_id"]
    return [event for event in events if event.get("run_id") == run_id]


def test_new_batch_stage_order_and_counts(batch, lifecycle_log):
    execute_batch(batch)
    events = read_events(lifecycle_log)

    assert names(events) == [
        "batch_started",
        "source_available",
        "source_checksum_calculated",
        "idempotency_checked",
        "processing_started",
        "processing_completed",
        "quality_metrics_generated",
        "s3_publication_started",
        "s3_publication_completed",
        "glue_registration_started",
        "glue_partition_verified",
        "reconciliation_started",
        "reconciliation_completed",
        "batch_completed",
    ]
    assert only(events, "source_available")["status"] == "EXISTS"
    assert only(events, "idempotency_checked")["status"] == "NEW"
    assert only(events, "s3_publication_completed")["status"] == "SUCCESS"
    assert only(events, "glue_partition_verified")["status"] == "CREATED"

    quality = only(events, "quality_metrics_generated")
    assert [quality[k] for k in (
        "rows_read", "valid_records", "warning_records", "quarantined_records"
    )] == [12, 8, 2, 2]

    result = only(events, "reconciliation_completed")
    assert result["status"] == "MATCH"
    assert result["expected_records"] == result["actual_records"] == 10
    assert result["difference"] == 0
    assert result["query_execution_id"] == read_ledger()[-1]["query_execution_id"]
    assert result["level"] == "INFO"


def test_existing_batch_verifies_without_reprocessing(batch, lifecycle_log):
    execute_batch(batch)
    batch[2].register_partition.return_value = False
    execute_batch(batch)

    events = last_run(lifecycle_log)
    assert only(events, "idempotency_checked")["status"] == "MATCH"
    assert only(events, "processing_skipped")["reason"] == "already_processed"
    assert only(events, "s3_publication_verified")["status"] == "EXISTS"
    assert only(events, "glue_partition_verified")["status"] == "EXISTS"
    assert only(events, "reconciliation_completed")["status"] == "MATCH"
    for absent in ("processing_started", "processing_completed",
                   "quality_metrics_generated", "s3_publication_started",
                   "s3_publication_completed"):
        assert absent not in names(events)
    batch[4].assert_called_once()
    batch[5].assert_called_once()


def test_existing_batch_backfills_s3(batch, lifecycle_log):
    execute_batch(batch)
    runner.batch_is_published_to_s3.return_value = False
    batch[2].register_partition.return_value = False
    execute_batch(batch)
    events = last_run(lifecycle_log)

    assert only(events, "s3_publication_started")["reason"] == "backfill"
    assert only(events, "s3_publication_completed")["status"] == "BACKFILLED"
    assert "s3_publication_verified" not in names(events)
    assert names(events).index("s3_publication_completed") < names(events).index(
        "glue_registration_started"
    )
    assert "processing_started" not in names(events)
    assert batch[5].call_count == 2
    assert read_ledger()[-1]["s3_publish_status"] == "BACKFILLED"


@pytest.mark.parametrize("existing", [False, True])
def test_disabled_publication_logs_bypassed_stages(batch, lifecycle_log, existing):
    if existing:
        execute_batch(batch)
    args = list(batch)
    args[1] = None
    original_calls = batch[3].reconcile_partition.call_count
    execute_batch(args)
    events = last_run(lifecycle_log)
    for event in ("s3_publication_skipped", "glue_registration_skipped",
                  "reconciliation_skipped"):
        assert only(events, event)["status"] == "SKIPPED"
    assert "reconciliation_started" not in names(events)
    assert batch[3].reconcile_partition.call_count == original_calls
    assert events[-1]["status"] == ("SKIPPED" if existing else "SUCCESS")


@pytest.mark.parametrize("dependency", [2, 3])
def test_disabled_catalog_or_reconciler(batch, lifecycle_log, dependency):
    args = list(batch)
    args[dependency] = None
    execute_batch(args)
    events = read_events(lifecycle_log)
    assert only(events, "reconciliation_skipped")["status"] == "SKIPPED"
    assert "reconciliation_started" not in names(events)
    if dependency == 2:
        assert only(events, "glue_registration_skipped")["status"] == "SKIPPED"
        assert "glue_registration_started" not in names(events)
    batch[3].reconcile_partition.assert_not_called()


def test_mismatch_logs_comparison_before_batch_failure(batch, lifecycle_log):
    batch[3].reconcile_partition.return_value.update(
        reconciliation_status="MISMATCH", athena_records=9, difference=-1
    )
    with pytest.raises(RuntimeError, match="MISMATCH"):
        execute_batch(batch)

    events = read_events(lifecycle_log)
    comparison = only(events, "reconciliation_completed")
    assert comparison["status"] == "MISMATCH"
    assert comparison["level"] == "ERROR"
    assert comparison["expected_records"] == 10
    assert comparison["actual_records"] == 9
    assert comparison["difference"] == -1
    assert comparison["query_execution_id"] == "query-123"
    assert "reconciliation_failed" not in names(events)
    assert events[-1]["event"] == "batch_failed"
    assert events[-1]["stage"] == "reconciliation"
    assert read_ledger()[-1]["reconciliation_status"] == "MISMATCH"
    assert "batch_completed" not in names(events)


def test_query_error_does_not_claim_comparison_completed(batch, lifecycle_log):
    batch[3].reconcile_partition.side_effect = TimeoutError("private error detail")
    with pytest.raises(TimeoutError):
        execute_batch(batch)
    events = read_events(lifecycle_log)
    failed = only(events, "reconciliation_failed")
    assert failed["status"] == "FAILED"
    assert failed["level"] == "ERROR"
    assert failed["error_type"] == "TimeoutError"
    assert "reconciliation_completed" not in names(events)
    assert "private error detail" not in str(events)
    assert events[-1]["stage"] == "reconciliation"
    assert read_ledger()[-1]["reconciliation_status"] == "FAILED"


@pytest.mark.parametrize(
    "dependency,stage,absent",
    [(4, "processing", "processing_completed"),
     (5, "publication", "s3_publication_completed"),
     (2, "catalog", "glue_partition_verified")],
)
def test_failed_stage_never_emits_success(batch, lifecycle_log, dependency, stage, absent):
    operation = batch[dependency]
    if dependency == 2:
        operation = operation.register_partition
    operation.side_effect = RuntimeError("simulated failure")
    with pytest.raises(RuntimeError):
        execute_batch(batch)
    events = read_events(lifecycle_log)
    assert absent not in names(events)
    assert "reconciliation_started" not in names(events)
    assert events[-1]["event"] == "batch_failed"
    assert events[-1]["stage"] == stage
    assert read_ledger()[-1]["status"] == "FAILED"
    batch[3].reconcile_partition.assert_not_called()


@pytest.mark.parametrize("downloaded", [True, False])
def test_download_stage(batch, lifecycle_log, monkeypatch, downloaded):
    Path(batch[0].input_path).unlink()

    def download(*, source_file, destination_path):
        if downloaded:
            destination_path.write_bytes(b"downloaded")
        return downloaded

    monkeypatch.setattr(runner, "download_tlc_file", Mock(side_effect=download))
    if downloaded:
        execute_batch(batch)
    else:
        with pytest.raises(RuntimeError, match="Failed to download"):
            execute_batch(batch)

    events = read_events(lifecycle_log)
    assert only(events, "source_download_started")["status"] == "STARTED"
    if downloaded:
        assert only(events, "source_available")["status"] == "DOWNLOADED"
        assert "source_checksum_calculated" in names(events)
    else:
        assert "source_available" not in names(events)
        assert "source_checksum_calculated" not in names(events)
        assert events[-1]["stage"] == "source"
        batch[4].assert_not_called()


@pytest.mark.parametrize("failure", [None, "initialization", "execution", "cleanup"])
def test_pipeline_terminal_events(lifecycle_log, monkeypatch, failure):
    spark = Mock()
    session = Mock()
    session.builder.appName.return_value.getOrCreate.return_value = spark
    monkeypatch.setattr(runner, "configure_logging", Mock())
    monkeypatch.setattr(runner, "import_module", Mock(return_value=Mock(SparkSession=session)))
    storage_factory = Mock(return_value=None)
    monkeypatch.setattr(runner, "build_s3_storage", storage_factory)
    monkeypatch.setattr(runner, "build_glue_catalog", Mock(return_value=None))
    monkeypatch.setattr(runner, "build_athena_reconciler", Mock(return_value=None))
    process = Mock()
    monkeypatch.setattr(runner, "process_batch", process)

    if failure == "initialization":
        storage_factory.side_effect = RuntimeError("initialization failed")
    elif failure == "execution":
        process.side_effect = RuntimeError("processing failed")
    elif failure == "cleanup":
        spark.stop.side_effect = RuntimeError("cleanup failed")

    if failure:
        with pytest.raises(RuntimeError):
            runner.main()
    else:
        runner.main()

    events = read_events(lifecycle_log)
    assert names(events) == [
        "pipeline_started",
        "pipeline_failed" if failure else "pipeline_completed",
    ]
    assert events[-1]["status"] == ("FAILED" if failure else "SUCCESS")
    if failure:
        assert events[-1]["level"] == "ERROR"
        assert events[-1]["error_type"] == "RuntimeError"
        assert events[-1]["stage"] == failure
    if failure == "initialization":
        spark.stop.assert_not_called()
        process.assert_not_called()
    else:
        spark.stop.assert_called_once()
    runner.configure_logging.assert_called_once_with()


@pytest.mark.parametrize(
    "operation,stage,absent",
    [
        ("calculate_file_checksum", "checksum", "source_checksum_calculated"),
        ("successful_batch_exists", "idempotency", "idempotency_checked"),
    ],
)
def test_preflight_failure_reports_stage(
    batch, lifecycle_log, monkeypatch, operation, stage, absent
):
    monkeypatch.setattr(runner, operation, Mock(side_effect=OSError("preflight failed")))
    with pytest.raises(OSError):
        execute_batch(batch)
    events = read_events(lifecycle_log)
    assert absent not in names(events)
    assert "processing_started" not in names(events)
    assert events[-1]["event"] == "batch_failed"
    assert events[-1]["stage"] == stage
    batch[4].assert_not_called()
