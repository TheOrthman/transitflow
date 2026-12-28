# ADR 004 — Monotonic performance metrics

**Status:** Accepted for implementation.

## Context

TransitFlow's stage events distinguish successful, skipped and failed work.
Operators also need elapsed time and processing throughput to identify
bottlenecks without repeating already-completed Spark jobs.

## Decision

Use the Python standard library's `time.perf_counter_ns()` to measure elapsed
intervals, and keep UTC timestamps for human-readable event time and the
existing run ledger. Emit numeric metrics in the existing JSONL log format.

- `duration_ms` is elapsed milliseconds, rounded to three decimal places.
  Source availability includes the local existence check and a download if
  needed. It is not a separately measured network transfer time.
- `processing_completed` measures the Spark pipeline call, including local
  output writes and quality computation. `rows_per_second` divides rows read
  by the unrounded elapsed seconds (rounded to two decimal places). Zero
  elapsed time omits throughput; zero input rows with elapsed time yield zero.
- S3 verification and upload are timed separately on backfill:
  `s3_publication_check_incomplete` and `s3_publication_completed`.
- Glue timing includes its verification/registration routine. Athena timing
  includes historical count recovery when applicable and reconciliation query
  execution, polling and result retrieval. These are wall elapsed intervals,
  not the external services' internal execution-time metrics.
- `batch_completed` reports the total elapsed batch time even on an
  idempotent skip; `batch_failed` reports elapsed time up to failure and
  `stage_duration_ms` for the active stage (the upload interval for a failing
  backfill). `pipeline_completed` and `pipeline_failed` measure the overall
  invocation following logging setup, including AWS/Spark initialization and
  Spark cleanup when invoked.
- Skipped operations never emit fabricated operation durations or processing
  rates. Quality counts are computed inside the timed Spark operation;
  their existing standalone event does not imply a separate timed operation.

These measurements include small Python/logging orchestration overhead.
Stage times do not necessarily sum exactly to total duration. The run ledger,
idempotency rules, S3/Glue/Athena configuration and log rotation policy remain
unchanged. Metrics are not stored in an additional AWS service. Historical
performance aggregation and alerting are future work.

## Verification

Use a deterministic fake monotonic clock in automated tests. Test new batches,
existing batches, backfills, disabled stages, failures, mismatches, zero rows
and zero duration, and pipeline initialization/cleanup. No live cloud connection
or real sleep is required by the timing unit tests.
