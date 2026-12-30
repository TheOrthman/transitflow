# ADR 005 — Deterministic failure classification

**Status:** Accepted for implementation.

## Context

Structured stage events and monotonic timings indicate where work failed,
but operators also need a consistent category, retry guidance and a recommended
action. Arbitrary exception messages are unsuitable as machine-readable
categories and may contain sensitive details.

## Decision

Add a single classifier and a frozen failure metadata record:

- `failure_category`: stable operational category.
- `failure_stage`: the actual failed stage, including in the outer pipeline
  execution event.
- `retryable`: whether the classified evidence suggests a potentially transient
  cause. This is advisory; it is **not** permission to retry a whole batch.
- `recommended_action`: a fixed operator-facing message.

Use explicit exception types for source acquisition failure and reconciliation
mismatch (both remain RuntimeError subclasses). Prefer structured AWS service
error codes, known SDK and transport exception types, and HTTP status codes over
free-text matching. Recognize only the narrow missing-required-columns
ValueError prefix and known structured Spark schema conditions; other errors
fall back to their stage category or UNKNOWN_ERROR. Do not guess an HTTP code or
network cause when the downloader returns only False. Treat a generic
operation timeout conservatively and an Athena timeout as requiring inspection
of the potentially outstanding query.

Include classification in failed batch ledger entries and relevant structured
events, and carry the metadata to the outer pipeline event without replacing
the original exception. Successful and skipped records have no failure fields.
Keep original messages in the existing local ledger and console behavior; do
not copy exception messages, URLs, tokens or arbitrary service responses into
the new structured fields. These additions do not sanitize historical ledger
error_message values, so logs and ledgers remain private generated data.

When recording a failed batch itself fails, log a distinct ledger-persistence
failure and re-raise the original execution error. When Spark cleanup fails
after an execution failure, report the secondary failure separately and
preserve the primary exception. Do not claim that an unavailable ledger has been
updated successfully.

## Consequences

Operators can filter errors by category, identify the actual failed stage, and
distinguish potentially transient transport/service failures from authorization,
schema, integrity and other failures requiring investigation. All retry actions
remain manual in this phase; there are no new retry loops, AWS services, IAM
changes, download policy changes or automated repairs. The existing downloader's
own retry behavior and reconciliation/idempotency rules are unchanged.

## Verification

Test known and unknown AWS codes, SDK/transport exceptions, structured Spark
schema conditions, local filesystem errors, source acquisition and reconciliation
failures, category/stage propagation across logs and ledger, success without
failure metadata, and secondary ledger/cleanup errors without masking the
primary failure. Run all orchestration tests and the complete project regression
suite before a separate controlled failure smoke test.
