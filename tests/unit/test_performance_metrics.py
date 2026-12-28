"""Deterministic timing tests; no sleeps, Spark jobs or AWS calls."""

from pathlib import Path
from unittest.mock import Mock

import pytest

import run_batches as runner
from test_run_batches import batch
from test_batch_lifecycle import lifecycle_log, read_events, read_ledger, execute_batch
from test_stage_instrumentation import only, last_run, names


class FakeClock:
    """Monotonic clock advanced only by the simulated operations."""
    def __init__(self):
        self.now_ns = 1_000_000_000

    def __call__(self):
        return self.now_ns

    def advance(self, milliseconds):
        self.now_ns += milliseconds * 1_000_000


@pytest.fixture
def clock(monkeypatch):
    instance = FakeClock()
    monkeypatch.setattr(runner, "perf_counter_ns", instance)
    return instance


def timed(mock, clock, milliseconds):
    def operation(*args, **kwargs):
        clock.advance(milliseconds)
        return mock.return_value
    mock.side_effect = operation


def time_batch_operations(batch, monkeypatch, clock):
    checksum = runner.calculate_file_checksum
    historical = runner.successful_batch_exists

    def calculate(*args, **kwargs):
        clock.advance(20)
        return checksum(*args, **kwargs)

    def check(*args, **kwargs):
        clock.advance(10)
        return historical(*args, **kwargs)

    monkeypatch.setattr(runner, "calculate_file_checksum", calculate)
    monkeypatch.setattr(runner, "successful_batch_exists", check)
    timed(batch[4], clock, 2_000)
    timed(batch[5], clock, 500)
    timed(batch[2].register_partition, clock, 100)
    timed(batch[3].reconcile_partition, clock, 250)
    timed(runner.batch_is_published_to_s3, clock, 50)


def test_new_batch_durations_and_throughput(batch, lifecycle_log, clock, monkeypatch):
    time_batch_operations(batch, monkeypatch, clock)
    execute_batch(batch)
    events = read_events(lifecycle_log)
    expected = {
        "source_available": 0,
        "source_checksum_calculated": 20,
        "idempotency_checked": 10,
        "processing_completed": 2_000,
        "s3_publication_completed": 500,
        "glue_partition_verified": 100,
        "reconciliation_completed": 250,
        "batch_completed": 2_880,
    }
    for event, duration in expected.items():
        assert only(events, event)["duration_ms"] == duration

    processing = only(events, "processing_completed")
    assert processing["rows_read"] == 12
    assert processing["rows_per_second"] == 6
    # Counts are from this run, not the historically processed batch.
    assert "rows_per_second" not in only(events, "quality_metrics_generated")
    assert "duration_ms" not in only(events, "quality_metrics_generated")
    assert read_ledger()[-1]["status"] == "SUCCESS"


def test_download_duration(batch, lifecycle_log, clock, monkeypatch):
    Path(batch[0].input_path).unlink()

    def download(*, source_file, destination_path):
        clock.advance(300)
        destination_path.write_bytes(b"downloaded")
        return True

    monkeypatch.setattr(runner, "download_tlc_file", download)
    execute_batch(batch)
    source = only(read_events(lifecycle_log), "source_available")
    assert source["status"] == "DOWNLOADED"
    assert source["duration_ms"] == 300


def test_existing_batch_only_times_executed_work(batch, lifecycle_log, clock, monkeypatch):
    time_batch_operations(batch, monkeypatch, clock)
    execute_batch(batch)
    batch[2].register_partition.return_value = False
    execute_batch(batch)
    events = last_run(lifecycle_log)
    assert "duration_ms" not in only(events, "processing_skipped")
    assert all("rows_per_second" not in event for event in events)
    assert "processing_completed" not in names(events)
    assert only(events, "s3_publication_verified")["duration_ms"] == 50
    assert only(events, "glue_partition_verified")["duration_ms"] == 100
    assert only(events, "reconciliation_completed")["duration_ms"] == 250
    assert only(events, "batch_completed")["duration_ms"] == 430
    batch[4].assert_called_once()


def test_backfill_duration_excludes_s3_verification(batch, lifecycle_log, clock, monkeypatch):
    time_batch_operations(batch, monkeypatch, clock)
    execute_batch(batch)
    batch[2].register_partition.return_value = False
    runner.batch_is_published_to_s3.return_value = False
    execute_batch(batch)
    events = last_run(lifecycle_log)
    assert only(events, "s3_publication_check_incomplete")["duration_ms"] == 50
    completed = only(events, "s3_publication_completed")
    assert completed["status"] == "BACKFILLED"
    assert completed["duration_ms"] == 500
    assert only(events, "batch_completed")["duration_ms"] == 930
    assert all("rows_per_second" not in event for event in events)


@pytest.mark.parametrize("dependency", [1, 2, 3])
def test_disabled_stages_do_not_emit_fake_durations(batch, lifecycle_log, clock, dependency):
    args = list(batch)
    args[dependency] = None
    execute_batch(args)
    events = read_events(lifecycle_log)
    for event in events:
        if event["status"] == "SKIPPED" and event["event"] != "batch_completed":
            assert "duration_ms" not in event
    assert "duration_ms" in only(events, "batch_completed")


def test_skipped_batch_reports_total_but_does_not_append_ledger(
    batch, lifecycle_log, clock, monkeypatch
):
    time_batch_operations(batch, monkeypatch, clock)
    execute_batch(batch)
    args = list(batch)
    args[1] = None
    execute_batch(args)
    events = last_run(lifecycle_log)
    assert only(events, "batch_completed")["status"] == "SKIPPED"
    assert only(events, "batch_completed")["duration_ms"] == 30
    assert len(read_ledger()) == 1


@pytest.mark.parametrize(
    "dependency,stage",
    [(4, "processing"), (5, "publication"), (2, "catalog"), (3, "reconciliation")],
)
def test_failed_stage_timing(batch, lifecycle_log, clock, monkeypatch, dependency, stage):
    time_batch_operations(batch, monkeypatch, clock)
    operation = batch[dependency]
    if dependency == 2:
        operation = operation.register_partition
    if dependency == 3:
        operation = operation.reconcile_partition

    def fail(*args, **kwargs):
        clock.advance(25)
        raise RuntimeError("simulated failure")

    operation.side_effect = fail
    with pytest.raises(RuntimeError):
        execute_batch(batch)
    events = read_events(lifecycle_log)
    failed = only(events, "batch_failed")
    assert failed["stage"] == stage
    assert failed["stage_duration_ms"] == 25
    assert failed["duration_ms"] >= failed["stage_duration_ms"]
    assert "batch_completed" not in names(events)
    if dependency == 3:
        assert only(events, "reconciliation_failed")["duration_ms"] == 25
    if dependency == 4:
        assert all("rows_per_second" not in event for event in events)


def test_mismatch_duration_is_recorded(batch, lifecycle_log, clock, monkeypatch):
    time_batch_operations(batch, monkeypatch, clock)
    batch[3].reconcile_partition.return_value.update(
        reconciliation_status="MISMATCH", athena_records=9, difference=-1
    )
    with pytest.raises(RuntimeError, match="MISMATCH"):
        execute_batch(batch)
    events = read_events(lifecycle_log)
    result = only(events, "reconciliation_completed")
    assert result["status"] == "MISMATCH"
    assert result["duration_ms"] == 250
    assert only(events, "batch_failed")["stage_duration_ms"] == 250


def test_zero_duration_omits_undefined_throughput(batch, lifecycle_log, clock):
    execute_batch(batch)
    event = only(read_events(lifecycle_log), "processing_completed")
    assert event["duration_ms"] == 0
    assert "rows_per_second" not in event


def test_zero_rows_has_zero_throughput(batch, lifecycle_log, clock, monkeypatch):
    time_batch_operations(batch, monkeypatch, clock)
    batch[4].return_value.update(
        rows_read=0, valid_records=0, warning_records=0, quarantined_records=0
    )
    batch[3].reconcile_partition.return_value.update(
        expected_records=0, athena_records=0
    )
    execute_batch(batch)
    event = only(read_events(lifecycle_log), "processing_completed")
    assert event["rows_read"] == 0
    assert event["rows_per_second"] == 0


def test_throughput_uses_unrounded_interval():
    assert runner.elapsed_ms(0, 123_456) == 0.123
    assert runner.rows_per_second(10, 0, 123_456) == 81_000.52


@pytest.mark.parametrize("failure", [None, "initialization", "execution", "cleanup"])
def test_pipeline_duration_includes_initialization_and_cleanup(
    lifecycle_log, clock, monkeypatch, failure
):
    spark = Mock()
    session = Mock()
    session.builder.appName.return_value.getOrCreate.return_value = spark
    monkeypatch.setattr(runner, "configure_logging", Mock())
    monkeypatch.setattr(
        runner, "import_module", Mock(return_value=Mock(SparkSession=session))
    )
    monkeypatch.setattr(runner, "build_glue_catalog", Mock(return_value=None))
    monkeypatch.setattr(runner, "build_athena_reconciler", Mock(return_value=None))
    monkeypatch.setattr(runner, "BATCHES", [runner.BATCHES[0]])

    def initialize():
        clock.advance(10)
        if failure == "initialization":
            raise RuntimeError("initialization failed")

    def process(**kwargs):
        clock.advance(100)
        if failure == "execution":
            raise RuntimeError("execution failed")

    def cleanup():
        clock.advance(5)
        if failure == "cleanup":
            raise RuntimeError("cleanup failed")

    monkeypatch.setattr(runner, "build_s3_storage", initialize)
    monkeypatch.setattr(runner, "process_batch", process)
    spark.stop.side_effect = cleanup
    if failure:
        with pytest.raises(RuntimeError):
            runner.main()
    else:
        runner.main()

    events = read_events(lifecycle_log)
    assert "duration_ms" not in only(events, "pipeline_started")
    terminal = only(events, "pipeline_failed" if failure else "pipeline_completed")
    assert terminal["duration_ms"] == (10 if failure == "initialization" else 115)
    if failure:
        assert terminal["stage"] == failure
