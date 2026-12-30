"""Deterministic failure metadata. Classification never performs a retry."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import socket
import ssl
from urllib.error import HTTPError, URLError

from botocore.exceptions import BotoCoreError, ClientError

from src.reconciliation.athena_reconciler import (
    AthenaQueryError,
    AthenaQueryTimeoutError,
)


class SourceUnavailableError(RuntimeError):
    """The downloader did not provide a usable source file."""


class ReconciliationMismatchError(RuntimeError):
    """The observed and expected curated record counts differ."""


@dataclass(frozen=True)
class FailureInfo:
    failure_category: str
    failure_stage: str
    retryable: bool
    recommended_action: str

    def fields(self) -> dict[str, str | bool]:
        return asdict(self)


# Retryable means potentially transient, NOT permission to rerun a whole batch.
# Actions are fixed messages: never inject exception strings or response data.
POLICIES: dict[str, tuple[bool, str]] = {
    "AUTHENTICATION_ERROR": (
        False, "Verify the AWS identity, SSO session and system clock; reauthenticate."
    ),
    "PERMISSION_ERROR": (
        False, "Review IAM or local file permissions without granting unnecessary access."
    ),
    "SOURCE_UNAVAILABLE": (
        False, "Inspect source availability and download metadata before retrying."
    ),
    "SCHEMA_ERROR": (
        False, "Inspect the source schema and validation contract; correct the incompatibility."
    ),
    "NETWORK_ERROR": (
        True, "Verify operation state and connectivity before a bounded retry."
    ),
    "OPERATION_TIMEOUT": (
        False, "Inspect the operation state before deciding whether retry is safe."
    ),
    "TLS_ERROR": (
        False, "Inspect network trust and certificate configuration; keep verification enabled."
    ),
    "SERVICE_THROTTLED": (
        True, "Verify operation state and service limits before a bounded retry with backoff."
    ),
    "SERVICE_ERROR": (
        True, "Check service health and operation state before a bounded retry."
    ),
    "RECONCILIATION_MISMATCH": (
        False, "Investigate the Spark counts, published objects and Glue partition location."
    ),
    "RECONCILIATION_TIMEOUT": (
        False, "Inspect the existing Athena query state before submitting another query."
    ),
    "RECONCILIATION_ERROR": (
        False, "Inspect Athena query state, results and historical processing counts."
    ),
    "PROCESSING_ERROR": (
        False, "Inspect the Spark error and local outputs before reprocessing."
    ),
    "PUBLICATION_ERROR": (
        False, "Inspect S3 output completeness and checksums before republishing."
    ),
    "CATALOG_ERROR": (
        False, "Inspect the Glue table and partition state before changing the catalog."
    ),
    "CHECKSUM_ERROR": (
        False, "Inspect the raw file and filesystem before recalculating the checksum."
    ),
    "LEDGER_ERROR": (
        False, "Inspect the local run ledger and recover its state before rerunning."
    ),
    "INITIALIZATION_ERROR": (
        False, "Inspect the runtime configuration, credentials and Spark startup."
    ),
    "CLEANUP_ERROR": (
        False, "Inspect resource cleanup and verify that the Spark session has stopped."
    ),
    "UNKNOWN_ERROR": (
        False, "Inspect the original error and execution context before taking action."
    ),
}

_AUTH_CODES = frozenset({
    "expiredtoken", "expiredtokenexception", "invalidclienttokenid",
    "invalidtoken", "unrecognizedclientexception", "signaturedoesnotmatch",
    "requestexpired", "requesttimetooskewed", "invalidsignatureexception",
    "missingauthenticationtoken", "missingauthenticationtokenexception",
})
_PERMISSION_CODES = frozenset({
    "accessdenied", "accessdeniedexception", "unauthorizedoperation",
    "forbidden", "authorizationerror", "permissiondenied", "kmsaccessdeniedexception",
})
_THROTTLE_CODES = frozenset({
    "throttling", "throttlingexception", "toomanyrequestsexception",
    "slowdown", "requestlimitexceeded", "requestthrottled",
    "requestthrottledexception", "provisionedthroughputexceededexception",
})
_SERVICE_CODES = frozenset({
    "internalerror", "internalfailure", "internalservererror",
    "internalserverexception", "serviceunavailable", "serviceunavailableexception",
})
_AUTH_SDK_TYPES = frozenset({
    "UnauthorizedSSOTokenError", "SSOTokenLoadError", "NoCredentialsError",
    "PartialCredentialsError", "CredentialRetrievalError", "TokenRetrievalError",
})
_NETWORK_SDK_TYPES = frozenset({
    "EndpointConnectionError", "ConnectTimeoutError", "ReadTimeoutError",
    "ConnectionClosedError", "ProxyConnectionError",
})
_SCHEMA_CONDITIONS = frozenset({
    "UNRESOLVED_COLUMN", "UNRESOLVED_FIELD", "DATATYPE_MISMATCH",
    "INCOMPATIBLE_DATA_FOR_TABLE", "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE",
})
_STAGE_FALLBACK = {
    "source": "SOURCE_UNAVAILABLE",
    "checksum": "CHECKSUM_ERROR",
    "idempotency": "LEDGER_ERROR",
    "processing": "PROCESSING_ERROR",
    "publication": "PUBLICATION_ERROR",
    "catalog": "CATALOG_ERROR",
    "reconciliation": "RECONCILIATION_ERROR",
    "completion": "LEDGER_ERROR",
    "initialization": "INITIALIZATION_ERROR",
    "cleanup": "CLEANUP_ERROR",
}


def _info(category: str, stage: str) -> FailureInfo:
    retryable, action = POLICIES[category]
    return FailureInfo(category, stage, retryable, action)


def _http_category(status: object, stage: str, *, source_http: bool = False) -> str | None:
    if status == 401:
        return "AUTHENTICATION_ERROR"
    if status == 403:
        return "PERMISSION_ERROR"
    if status == 404 and source_http and stage == "source":
        return "SOURCE_UNAVAILABLE"
    if status == 429:
        return "SERVICE_THROTTLED"
    if isinstance(status, int) and 500 <= status <= 599:
        return "SERVICE_ERROR"
    return None


def _client_error_category(exc: ClientError, stage: str) -> str | None:
    response = exc.response
    if not isinstance(response, dict):
        return None
    error = response.get("Error")
    code = error.get("Code") if isinstance(error, dict) else None
    code = code.casefold() if isinstance(code, str) else None
    if code in _AUTH_CODES:
        return "AUTHENTICATION_ERROR"
    if code in _PERMISSION_CODES:
        return "PERMISSION_ERROR"
    if code in _THROTTLE_CODES:
        return "SERVICE_THROTTLED"
    if code in _SERVICE_CODES:
        return "SERVICE_ERROR"
    metadata = response.get("ResponseMetadata")
    status = metadata.get("HTTPStatusCode") if isinstance(metadata, dict) else None
    return _http_category(status, stage)


def _schema_error(exc: Exception, stage: str) -> bool:
    if stage != "processing":
        return False
    # The explicit required-column validation raises ValueError. Only recognize
    # this narrow prefix; arbitrary ValueErrors are not necessarily schema issues.
    if isinstance(exc, ValueError) and str(exc).lower().startswith("missing required columns"):
        return True
    # Spark exposes structured error conditions; do not parse arbitrary JVM text.
    if type(exc).__module__.startswith("pyspark."):
        condition = getattr(exc, "getCondition", None)
        if not callable(condition):
            condition = getattr(exc, "getErrorClass", None)
        if callable(condition):
            try:
                code = condition()
            except Exception:
                return False
            return isinstance(code, str) and code.split(".", 1)[0] in _SCHEMA_CONDITIONS
    return False


def classify_failure(exc: Exception, stage: str) -> FailureInfo:
    """Classify an original exception, using specific evidence before stage fallback."""
    if isinstance(exc, SourceUnavailableError):
        return _info("SOURCE_UNAVAILABLE", stage)
    if isinstance(exc, ReconciliationMismatchError):
        return _info("RECONCILIATION_MISMATCH", stage)
    if isinstance(exc, AthenaQueryTimeoutError):
        return _info("RECONCILIATION_TIMEOUT", stage)
    if isinstance(exc, AthenaQueryError):
        return _info("RECONCILIATION_ERROR", stage)
    if isinstance(exc, ClientError):
        category = _client_error_category(exc, stage)
        if category is not None:
            return _info(category, stage)
    if isinstance(exc, BotoCoreError):
        names = {base.__name__ for base in type(exc).__mro__}
        if names & _AUTH_SDK_TYPES:
            return _info("AUTHENTICATION_ERROR", stage)
        if "SSLError" in names:
            return _info("TLS_ERROR", stage)
        if names & _NETWORK_SDK_TYPES:
            return _info("NETWORK_ERROR", stage)
    if isinstance(exc, HTTPError):
        category = _http_category(exc.code, stage, source_http=True)
        if category is not None:
            return _info(category, stage)
    reason = exc.reason if isinstance(exc, URLError) and not isinstance(exc, HTTPError) else exc
    if isinstance(reason, ssl.SSLError):
        return _info("TLS_ERROR", stage)
    if isinstance(reason, TimeoutError) and stage == "reconciliation":
        # A query may have been submitted already; do not recommend resubmission.
        return _info("RECONCILIATION_TIMEOUT", stage)
    if isinstance(reason, (ConnectionError, socket.gaierror)) or (
        isinstance(exc, URLError) and isinstance(reason, TimeoutError)
    ):
        return _info("NETWORK_ERROR", stage)
    if isinstance(reason, TimeoutError):
        return _info("OPERATION_TIMEOUT", stage)
    if isinstance(exc, PermissionError):
        return _info("PERMISSION_ERROR", stage)
    if isinstance(exc, FileNotFoundError) and stage in {"source", "checksum"}:
        return _info("SOURCE_UNAVAILABLE", stage)
    if _schema_error(exc, stage):
        return _info("SCHEMA_ERROR", stage)
    return _info(_STAGE_FALLBACK.get(stage, "UNKNOWN_ERROR"), stage)


def remember_failure(exc: Exception, info: FailureInfo) -> None:
    """Attach metadata for the outer pipeline event without replacing the exception."""
    try:
        setattr(exc, "_transitflow_failure_info", info)
    except Exception:
        # Some third-party exception objects cannot accept attributes.
        # Classification is still present in the batch log and ledger.
        pass


def pipeline_failure_info(exc: Exception, stage: str) -> FailureInfo:
    """Preserve the actual failed batch stage in the outer execution event."""
    if stage == "execution":
        info = getattr(exc, "_transitflow_failure_info", None)
        if isinstance(info, FailureInfo):
            return info
    return classify_failure(exc, stage)
