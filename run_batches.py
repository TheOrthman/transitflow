from __future__ import annotations

import sys
from importlib import import_module
from pathlib import Path
from time import perf_counter_ns
from typing import Any

# The storage modules are imported dynamically below.  Use editor-safe type
# aliases here so static analysis does not require resolving the local package.
GlueCatalogType = Any
S3StorageType = Any

# -------------------------------------------------------------------
# Project root / imports
# -------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.config import BatchConfig
from src.common.logging import configure_logging, get_logger
from src.common.failure_classification import (
    ReconciliationMismatchError,
    SourceUnavailableError,
    classify_failure,
    pipeline_failure_info,
    remember_failure,
)
from src.common.run_context import (
    calculate_file_checksum,
    generate_run_id,
    get_processed_counts,
    successful_batch_exists,
    utc_now,
    write_run_record,
)
from src.reconciliation.athena_reconciler import AthenaReconciler
from src.ingestion.tlc_downloader import download_tlc_file
from src.pipeline.batch_pipeline import run_batch_pipeline
batch_publisher = import_module("src.storage.batch_publisher")
batch_is_published_to_s3 = batch_publisher.batch_is_published_to_s3
publish_batch_to_s3 = batch_publisher.publish_batch_to_s3
GlueCatalog = import_module("src.storage.glue_catalog").GlueCatalog
S3Storage = import_module("src.storage.s3_storage").S3Storage
logger = get_logger("pipeline")


# -------------------------------------------------------------------
# Runtime configuration
# -------------------------------------------------------------------

ENABLE_S3_PUBLISH = True
ENABLE_GLUE_REGISTRATION = True
ENABLE_ATHENA_RECONCILIATION = True

AWS_PROFILE = "transitflow-lp"
AWS_REGION = "eu-west-1"

S3_BUCKET = "transitflow-data-1789925359"

GLUE_DATABASE = "transitflow"
GLUE_TABLE = "curated_yellow_taxi"
ATHENA_OUTPUT_LOCATION = "s3://transitflow-data-1789925359/athena-results/"


BATCHES = [
    BatchConfig(
        dataset="yellow_taxi",
        source_prefix="yellow_tripdata",
        year=2025,
        month=month,
    )
    for month in range(1, 9)
]


# -------------------------------------------------------------------
# AWS clients
# -------------------------------------------------------------------

def build_s3_storage() -> S3StorageType | None:
    """
    Build the TransitFlow S3 storage client.

    Local development uses the AWS SSO profile.
    In Glue/EMR later, profile_name can be omitted so boto3 uses
    the attached IAM role.
    """
    if not ENABLE_S3_PUBLISH:
        return None

    return S3Storage(
        bucket=S3_BUCKET,
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )


def build_glue_catalog() -> GlueCatalogType | None:
    """
    Build the Glue catalog client used to register curated partitions.
    """
    if not ENABLE_S3_PUBLISH:
        return None

    if not ENABLE_GLUE_REGISTRATION:
        return None

    return GlueCatalog(
        database=GLUE_DATABASE,
        table=GLUE_TABLE,
        bucket=S3_BUCKET,
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )


def build_athena_reconciler() -> AthenaReconciler | None:
    if not (ENABLE_S3_PUBLISH and ENABLE_GLUE_REGISTRATION
            and ENABLE_ATHENA_RECONCILIATION):
        return None
    return AthenaReconciler(
        database=GLUE_DATABASE,
        table=GLUE_TABLE,
        output_location=ATHENA_OUTPUT_LOCATION,
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )


def elapsed_ms(start_ns: int, end_ns: int | None = None) -> float:
    """Convert a monotonic elapsed interval to milliseconds."""
    if end_ns is None:
        end_ns = perf_counter_ns()
    return round((end_ns - start_ns) / 1_000_000, 3)


def rows_per_second(rows: int, start_ns: int, end_ns: int) -> float | None:
    """Calculate throughput from the unrounded elapsed interval."""
    elapsed_ns = end_ns - start_ns
    if elapsed_ns <= 0:
        return None
    return round(rows * 1_000_000_000 / elapsed_ns, 2)


def reconcile_batch(
    reconciler: AthenaReconciler | None,
    config: BatchConfig,
    run_record: dict[str, Any],
) -> None:
    """Persist the comparison before raising on mismatch or query failure."""
    if reconciler is None or run_record.get("glue_partition_status") not in {
        "CREATED", "EXISTS"
    }:
        run_record["reconciliation_status"] = "DISABLED"
        log_batch_event(
            run_record, "reconciliation_skipped",
            "Athena reconciliation disabled or Glue unavailable",
            "reconciliation", "SKIPPED", reason="dependency_disabled",
        )
        return
    reconciliation_started_ns = perf_counter_ns()
    log_batch_event(
        run_record, "reconciliation_started",
        "Athena reconciliation started", "reconciliation", "STARTED",
    )
    try:
        if "valid_records" not in run_record:
            run_record.update(get_processed_counts(
                config.batch_id, run_record["source_checksum"]
            ))
        result = reconciler.reconcile_partition(
            year=config.year,
            month=config.month,
            expected_records=(run_record["valid_records"]
                              + run_record["warning_records"]),
        )
        run_record.update(result)
        if result["reconciliation_status"] not in {"MATCH", "MISMATCH"}:
            raise RuntimeError("Unexpected Athena reconciliation status")
    except Exception as exc:
        run_record["reconciliation_status"] = "FAILED"
        log_batch_event(
            run_record, "reconciliation_failed",
            "Athena reconciliation failed", "reconciliation", "FAILED",
            level="ERROR", error_type=type(exc).__name__,
            duration_ms=elapsed_ms(reconciliation_started_ns),
            **classify_failure(exc, "reconciliation").fields(),
        )
        raise

    reconciliation_status = result["reconciliation_status"]
    mismatch_error = None
    if reconciliation_status == "MISMATCH":
        mismatch_error = ReconciliationMismatchError(
            f"Athena reconciliation MISMATCH for {config.batch_id}: "
            f"expected {result['expected_records']}, "
            f"found {result['athena_records']}"
        )
    log_batch_event(
        run_record, "reconciliation_completed",
        "Athena record count compared with Spark count",
        "reconciliation", reconciliation_status,
        level="ERROR" if reconciliation_status == "MISMATCH" else "INFO",
        expected_records=result["expected_records"],
        actual_records=result["athena_records"],
        difference=result["difference"],
        query_execution_id=result["query_execution_id"],
        duration_ms=elapsed_ms(reconciliation_started_ns),
        **(classify_failure(mismatch_error, "reconciliation").fields()
           if mismatch_error is not None else {}),
    )
    if mismatch_error is not None:
        raise mismatch_error
    print(f"Athena reconciliation: MATCH ({result['athena_records']} records)")


def ensure_glue_partition(
    catalog: GlueCatalogType | None,
    config: BatchConfig,
) -> str:
    """
    Ensure the curated partition is registered in Glue.

    Returns:
        DISABLED
        CREATED
        EXISTS
    """
    if catalog is None:
        print("Glue registration disabled.")
        return "DISABLED"

    print("Checking Glue partition state...")

    created = catalog.register_partition(config)

    if created:
        print("Glue partition check: CREATED")
        print(
            f"Registered partition: "
            f"year={config.year}/month={config.month_string}"
        )
        return "CREATED"

    print("Glue partition check: EXISTS")
    print("Glue partition already registered.")

    return "EXISTS"


# -------------------------------------------------------------------
# Batch processing
# -------------------------------------------------------------------


def log_batch_event(
    run_record: dict[str, Any],
    event: str,
    message: str,
    stage: str,
    status: str | None = None,
    level: str = "INFO",
    **details: Any,
) -> None:
    """Emit a structured event with batch execution context."""

    context = {
        **details,
        "run_id": run_record["run_id"],
        "batch_id": run_record["batch_id"],
        "dataset": run_record["dataset"],
        "period": run_record["period"],
        "event": event,
        "stage": stage,
        "status": status,
    }

    logger.log(
        {
            "DEBUG": 10,
            "INFO": 20,
            "WARNING": 30,
            "ERROR": 40,
            "CRITICAL": 50,
        }[level],
        message,
        extra=context,
    )


def log_cloud_skipped(run_record: dict[str, Any]) -> None:
    """Explain the stages bypassed when S3 publishing is disabled."""
    log_batch_event(
        run_record, "s3_publication_skipped",
        "S3 publishing disabled", "publication", "SKIPPED",
        reason="s3_disabled",
    )
    log_batch_event(
        run_record, "glue_registration_skipped",
        "Glue registration skipped", "catalog", "SKIPPED",
        reason="s3_disabled",
    )


def register_partition_with_logging(
    catalog: GlueCatalogType | None,
    config: BatchConfig,
    run_record: dict[str, Any],
) -> str:
    """Instrument the existing Glue registration operation."""
    catalog_started_ns = perf_counter_ns()
    if catalog is not None:
        log_batch_event(
            run_record, "glue_registration_started",
            "Verifying Glue partition", "catalog", "STARTED",
        )
    status = ensure_glue_partition(catalog=catalog, config=config)
    if status == "DISABLED":
        log_batch_event(
            run_record, "glue_registration_skipped",
            "Glue registration disabled", "catalog", "SKIPPED",
            reason="catalog_disabled",
        )
    else:
        log_batch_event(
            run_record, "glue_partition_verified",
            "Glue partition registered or already correct",
            "catalog", status,
            duration_ms=elapsed_ms(catalog_started_ns),
        )
    return status


def process_batch(
    spark: Any,
    config: BatchConfig,
    storage: S3StorageType | None,
    catalog: GlueCatalogType | None,
    reconciler: AthenaReconciler | None = None,
) -> None:
    batch_started_ns = perf_counter_ns()
    run_id = generate_run_id()
    started_at = utc_now()

    source_path = Path(config.input_path)

    print("\n" + "=" * 72)
    print(f"Batch: {config.batch_id}")
    print(f"Source: {source_path}")
    print(f"Schema version: {config.schema_version}")
    print("=" * 72)

    run_record = {
        "run_id": run_id,
        "batch_id": config.batch_id,
        "dataset": config.dataset,
        "period": config.period,
        "source_file": config.source_file,
        "source_path": str(source_path),
        "schema_version": config.schema_version,
        "started_at": started_at,
        "status": "STARTED",
        "reconciliation_status": "NOT_RUN",
        "athena_reconciliation_enabled": reconciler is not None,
        "s3_publish_enabled": ENABLE_S3_PUBLISH,
        "glue_registration_enabled": ENABLE_GLUE_REGISTRATION,
    }

    current_stage = "initialization"
    stage_started_ns = perf_counter_ns()
    try:
        log_batch_event(
            run_record, event="batch_started",
            message="Batch execution started",
            stage="initialization", status="STARTED",
        )

        # -----------------------------------------------------------
        # 1. Ensure raw source exists locally
        # -----------------------------------------------------------

        current_stage = "source"
        stage_started_ns = perf_counter_ns()
        source_status = "EXISTS"
        if not source_path.exists():
            log_batch_event(
                run_record, "source_download_started",
                "Raw source download started", "source", "STARTED",
            )
            print("Source file missing locally.")
            print("Attempting download...")

            downloaded = download_tlc_file(
                source_file=config.source_file,
                destination_path=source_path,
            )

            if not downloaded:
                raise SourceUnavailableError(
                    f"Failed to download source file: "
                    f"{config.source_file}"
                )
            source_status = "DOWNLOADED"

        log_batch_event(
            run_record, "source_available",
            "Raw source available locally", "source", source_status,
            duration_ms=elapsed_ms(stage_started_ns),
        )

        # -----------------------------------------------------------
        # 2. Calculate source checksum
        # -----------------------------------------------------------

        current_stage = "checksum"
        stage_started_ns = perf_counter_ns()
        source_checksum = calculate_file_checksum(source_path)

        run_record["source_checksum"] = source_checksum

        print(f"Source checksum: {source_checksum}")
        log_batch_event(
            run_record, "source_checksum_calculated",
            "Raw source checksum calculated", "checksum", "SUCCESS",
            duration_ms=elapsed_ms(stage_started_ns),
        )

        # -----------------------------------------------------------
        # 3. Processing idempotency
        # -----------------------------------------------------------

        current_stage = "idempotency"
        stage_started_ns = perf_counter_ns()
        already_processed = successful_batch_exists(
            batch_id=config.batch_id,
            source_checksum=source_checksum,
        )

        log_batch_event(
            run_record, "idempotency_checked",
            "Historical processing state checked", "idempotency",
            "MATCH" if already_processed else "NEW",
            duration_ms=elapsed_ms(stage_started_ns),
        )

        # ===========================================================
        # EXISTING PROCESSED BATCH
        # ===========================================================

        if already_processed:
            print("Idempotency check: MATCH FOUND")
            print("Batch already processed successfully.")
            print("Skipping Spark processing.")

            run_record["processing_status"] = "SKIPPED_ALREADY_PROCESSED"
            log_batch_event(
                run_record, "processing_skipped",
                "Previously processed source; Spark work skipped",
                "processing", "SKIPPED", reason="already_processed",
            )

            # -------------------------------------------------------
            # 3a. S3 disabled
            # -------------------------------------------------------

            if storage is None:
                print("S3 publishing disabled.")
                log_cloud_skipped(run_record)
                log_batch_event(
                    run_record, "reconciliation_skipped",
                    "Athena reconciliation skipped", "reconciliation",
                    "SKIPPED", reason="s3_disabled",
                )
                log_batch_event(
                    run_record, event="batch_completed",
                    message="Previously processed batch skipped",
                    stage="completion", status="SKIPPED",
                    reason="already_processed_s3_disabled",
                    duration_ms=elapsed_ms(batch_started_ns),
                )
                return

            # -------------------------------------------------------
            # 3b. Check S3 independently
            # -------------------------------------------------------

            current_stage = "publication"
            stage_started_ns = perf_counter_ns()
            log_batch_event(
                run_record, "s3_publication_check_started",
                "Checking existing S3 publication", "publication", "STARTED",
            )
            print("Checking S3 publication state...")

            already_published = batch_is_published_to_s3(
                storage=storage,
                config=config,
                source_checksum=source_checksum,
            )

            publish_summary = None

            if already_published:
                print("S3 publication check: COMPLETE")
                print("Batch already published successfully.")

                s3_status = "EXISTS"
                log_batch_event(
                    run_record, "s3_publication_verified",
                    "Existing S3 publication confirmed",
                    "publication", "EXISTS",
                    duration_ms=elapsed_ms(stage_started_ns),
                )

            else:
                log_batch_event(
                    run_record, "s3_publication_check_incomplete",
                    "Existing S3 publication incomplete",
                    "publication", "INCOMPLETE",
                    duration_ms=elapsed_ms(stage_started_ns),
                )
                # Time the actual backfill separately from the check.
                stage_started_ns = perf_counter_ns()
                print("S3 publication check: INCOMPLETE")
                print(
                    "Publishing existing local outputs to S3..."
                )

                log_batch_event(
                    run_record, "s3_publication_started",
                    "Publishing existing local outputs",
                    "publication", "STARTED", reason="backfill",
                )
                publish_summary = publish_batch_to_s3(
                    storage=storage,
                    config=config,
                )

                s3_status = "BACKFILLED"
                log_batch_event(
                    run_record, "s3_publication_completed",
                    "Existing local outputs published",
                    "publication", "BACKFILLED",
                    duration_ms=elapsed_ms(stage_started_ns),
                )

                print(
                    f"S3 backfill complete: "
                    f"{config.batch_id}"
                )

            # -------------------------------------------------------
            # 3c. Check Glue independently
            # -------------------------------------------------------

            run_record["s3_publish_status"] = s3_status
            run_record["s3_bucket"] = storage.bucket

            current_stage = "catalog"
            stage_started_ns = perf_counter_ns()
            glue_status = register_partition_with_logging(
                catalog=catalog,
                config=config,
                run_record=run_record,
            )

            run_record.update(
                s3_publish_status=s3_status,
                s3_bucket=storage.bucket,
                glue_partition_status=glue_status,
            )
            if publish_summary is not None:
                for key in ("curated_object_count", "quarantine_object_count",
                            "quality_object_count"):
                    run_record[f"s3_{key}"] = publish_summary[key]
            current_stage = "reconciliation"
            stage_started_ns = perf_counter_ns()
            reconcile_batch(reconciler, config, run_record)
            current_stage = "completion"
            stage_started_ns = perf_counter_ns()
            if (s3_status == "BACKFILLED" or glue_status == "CREATED"
                    or run_record["reconciliation_status"] == "MATCH"):
                run_record.update(status="SUCCESS", completed_at=utc_now())
                write_run_record(run_record)

            log_batch_event(
                run_record, event="batch_completed",
                message="Previously processed batch execution completed",
                stage="completion",
                status="SUCCESS" if run_record["status"] == "SUCCESS" else "SKIPPED",
                reason="already_processed",
                duration_ms=elapsed_ms(batch_started_ns),
            )
            return

        # ===========================================================
        # NEW BATCH
        # ===========================================================

        print("Idempotency check: NEW BATCH")

        # -----------------------------------------------------------
        # 4. Run Spark pipeline
        # -----------------------------------------------------------

        current_stage = "processing"
        stage_started_ns = perf_counter_ns()
        log_batch_event(
            run_record, "processing_started",
            "Spark batch processing started", "processing", "STARTED",
        )
        summary = run_batch_pipeline(
            spark=spark,
            input_path=config.input_path,
            source_file=config.source_file,
            batch_id=config.batch_id,
            schema_version=config.schema_version,
            curated_output=config.curated_output,
            quarantine_output=config.quarantine_output,
            metrics_output=config.metrics_output,
        )

        run_record["rows_read"] = summary["rows_read"]
        run_record["valid_records"] = summary[
            "valid_records"
        ]
        run_record["warning_records"] = summary[
            "warning_records"
        ]
        run_record["quarantined_records"] = summary[
            "quarantined_records"
        ]

        run_record["processing_status"] = "SUCCESS"
        processing_finished_ns = perf_counter_ns()
        log_batch_event(
            run_record, "processing_completed",
            "Spark processing and local output writes completed",
            "processing", "SUCCESS",
            duration_ms=elapsed_ms(stage_started_ns, processing_finished_ns),
            rows_read=run_record["rows_read"],
            rows_per_second=rows_per_second(
                run_record["rows_read"], stage_started_ns, processing_finished_ns
            ),
        )
        log_batch_event(
            run_record, "quality_metrics_generated",
            "Spark quality counts recorded",
            "processing", "SUCCESS",
            rows_read=run_record["rows_read"],
            valid_records=run_record["valid_records"],
            warning_records=run_record["warning_records"],
            quarantined_records=run_record["quarantined_records"],
        )

        # -----------------------------------------------------------
        # 5. Publish new batch to S3
        # -----------------------------------------------------------

        if storage is not None:
            current_stage = "publication"
            stage_started_ns = perf_counter_ns()
            log_batch_event(
                run_record, "s3_publication_started",
                "Publishing new batch outputs", "publication", "STARTED",
            )
            print(
                "\nPublishing successful batch outputs to S3..."
            )

            publish_summary = publish_batch_to_s3(
                storage=storage,
                config=config,
            )

            run_record["s3_publish_status"] = "SUCCESS"
            run_record["s3_bucket"] = storage.bucket

            run_record[
                "s3_curated_object_count"
            ] = publish_summary[
                "curated_object_count"
            ]

            run_record[
                "s3_quarantine_object_count"
            ] = publish_summary[
                "quarantine_object_count"
            ]

            run_record[
                "s3_quality_object_count"
            ] = publish_summary[
                "quality_object_count"
            ]

            log_batch_event(
                run_record, "s3_publication_completed",
                "New batch outputs published", "publication", "SUCCESS",
                duration_ms=elapsed_ms(stage_started_ns),
            )

            # -------------------------------------------------------
            # 6. Register Glue partition
            # -------------------------------------------------------

            current_stage = "catalog"
            stage_started_ns = perf_counter_ns()
            glue_status = register_partition_with_logging(
                catalog=catalog,
                config=config,
                run_record=run_record,
            )

            run_record[
                "glue_partition_status"
            ] = glue_status

        else:
            log_cloud_skipped(run_record)
            run_record["s3_publish_status"] = "DISABLED"
            run_record[
                "glue_partition_status"
            ] = "DISABLED"

        # -----------------------------------------------------------
        # 7. Reconcile after Glue registration, then mark complete
        # -----------------------------------------------------------

        current_stage = "reconciliation"
        stage_started_ns = perf_counter_ns()
        reconcile_batch(reconciler, config, run_record)

        current_stage = "completion"
        stage_started_ns = perf_counter_ns()
        run_record["status"] = "SUCCESS"
        run_record["completed_at"] = utc_now()

        write_run_record(run_record)

        log_batch_event(
            run_record, event="batch_completed",
            message="Batch execution completed",
            stage="completion", status="SUCCESS",
            duration_ms=elapsed_ms(batch_started_ns),
            rows_read=run_record["rows_read"],
            valid_records=run_record["valid_records"],
            warning_records=run_record["warning_records"],
            quarantined_records=run_record["quarantined_records"],
        )

        print(f"\nBatch complete: {config.batch_id}")

    except Exception as exc:
        failed_ns = perf_counter_ns()
        run_record["status"] = "FAILED"
        run_record["completed_at"] = utc_now()
        run_record["error_type"] = type(exc).__name__
        run_record["error_message"] = str(exc)
        failure = classify_failure(exc, current_stage)
        run_record.update(failure.fields())
        remember_failure(exc, failure)

        if (
            ENABLE_S3_PUBLISH
            and "s3_publish_status" not in run_record
        ):
            run_record["s3_publish_status"] = "FAILED"

        if (
            ENABLE_GLUE_REGISTRATION
            and "glue_partition_status"
            not in run_record
        ):
            run_record["glue_partition_status"] = "FAILED"

        try:
            write_run_record(run_record)
        except Exception as ledger_exc:
            # Ledger unavailability must not hide the original batch failure.
            log_batch_event(
                run_record, event="failure_ledger_write_failed",
                message="Unable to persist the failed batch record",
                stage="completion", status="FAILED", level="ERROR",
                error_type=type(ledger_exc).__name__,
                **classify_failure(ledger_exc, "completion").fields(),
            )

        log_batch_event(
            run_record, event="batch_failed",
            message="Batch execution failed",
            stage=current_stage, status="FAILED", level="ERROR",
            error_type=type(exc).__name__,
            duration_ms=elapsed_ms(batch_started_ns, failed_ns),
            stage_duration_ms=elapsed_ms(stage_started_ns, failed_ns),
            **failure.fields(),
        )

        print(f"\nBatch failed: {config.batch_id}")
        print(f"{type(exc).__name__}: {exc}")

        raise


# -------------------------------------------------------------------
# Main
# -------------------------------------------------------------------

def main() -> None:
    configure_logging()
    pipeline_started_ns = perf_counter_ns()
    logger.info(
        "TransitFlow multi-batch pipeline started",
        extra={
            "event": "pipeline_started",
            "stage": "initialization",
            "status": "STARTED",
        },
    )

    print("TransitFlow multi-batch pipeline")
    print(
        f"S3 publishing enabled: "
        f"{ENABLE_S3_PUBLISH}"
    )
    print(
        f"Glue registration enabled: "
        f"{ENABLE_GLUE_REGISTRATION}"
    )

    current_stage = "initialization"
    try:
        storage = build_s3_storage()
        catalog = build_glue_catalog()
        reconciler = build_athena_reconciler()

        spark_session = import_module("pyspark.sql").SparkSession
        spark = (
            spark_session.builder
            .appName("TransitFlowBatchPipeline")
            .getOrCreate()
        )

        current_stage = "execution"
        failed_during_execution = False
        try:
            for config in BATCHES:
                process_batch(
                    spark=spark,
                    config=config,
                    storage=storage,
                    catalog=catalog,
                    reconciler=reconciler,
                )
            current_stage = "cleanup"

        except BaseException:
            failed_during_execution = True
            raise
        finally:
            try:
                spark.stop()
            except Exception as cleanup_exc:
                if not failed_during_execution:
                    raise
                # Report the secondary cleanup failure without masking the
                # exception that originally stopped batch execution.
                logger.error(
                    "Spark cleanup failed after an execution failure",
                    extra={
                        "event": "pipeline_cleanup_failed",
                        "stage": "cleanup",
                        "status": "FAILED",
                        "error_type": type(cleanup_exc).__name__,
                        **classify_failure(cleanup_exc, "cleanup").fields(),
                    },
                )

    except Exception as exc:
        logger.error(
            "TransitFlow multi-batch pipeline failed",
            extra={
                "event": "pipeline_failed",
                "stage": current_stage,
                "status": "FAILED",
                "error_type": type(exc).__name__,
                "duration_ms": elapsed_ms(pipeline_started_ns),
                **pipeline_failure_info(exc, current_stage).fields(),
            },
        )
        raise

    logger.info(
        "TransitFlow multi-batch pipeline completed",
        extra={
            "event": "pipeline_completed",
            "stage": "completion",
            "status": "SUCCESS",
            "duration_ms": elapsed_ms(pipeline_started_ns),
        },
    )


if __name__ == "__main__":
    main()
