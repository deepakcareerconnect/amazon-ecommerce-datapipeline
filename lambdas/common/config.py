"""Configuration and run-context helpers for pipeline Lambda functions."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Mapping

from common.errors import ConfigurationError, InvalidRunContextError

DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

DEFAULT_SCHEMA_VERSION = "1.0"
DEDUP_PRECEDENCE_VERSION = (
    "source_updated_at_desc>source_ingested_at_desc>source_record_hash_asc"
)


@dataclass(frozen=True)
class PipelineConfig:
    """Runtime configuration shared by all Lambda functions."""

    raw_bucket: str
    data_lake_bucket: str
    low_stock_threshold: int = 20
    top_products_per_category: int = 3
    log_level: str = "INFO"
    environment: str = "dev"
    lock_table_name: str = ""
    lock_lease_seconds: int = 7200
    schema_version: str = DEFAULT_SCHEMA_VERSION
    update_catalog_schema: bool = False


@dataclass(frozen=True)
class RunContext:
    """Identifiers that describe one pipeline execution."""

    ingestion_date: str
    run_id: str | None = None
    pipeline_execution_id: str | None = None

    @property
    def lock_key(self) -> str:
        return f"snapshot#{self.ingestion_date}"


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return value.strip()


def _int_env(name: str, default: int) -> int:
    raw = _env(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be an integer, got {raw!r}") from exc


def _bool_env(name: str, default: bool = False) -> bool:
    raw = _env(name)
    if raw is None:
        return default
    return raw.lower() in {"1", "true", "yes", "y", "on"}


def load_config() -> PipelineConfig:
    """Load configuration from environment variables.

    Existing ingestion variables (`S3_BUCKET`, `BRONZE_BUCKET`) are accepted as
    compatibility fallbacks, but new deployments should set `RAW_BUCKET` and
    `DATA_LAKE_BUCKET`.
    """

    raw_bucket = _env("RAW_BUCKET") or _env("S3_BUCKET") or "amazon-ecommerce-raw"
    data_lake_bucket = (
        _env("DATA_LAKE_BUCKET")
        or _env("BRONZE_BUCKET")
        or "amazon-ecommerce-data-lake"
    )

    return PipelineConfig(
        raw_bucket=raw_bucket,
        data_lake_bucket=data_lake_bucket,
        low_stock_threshold=_int_env("LOW_STOCK_THRESHOLD", 20),
        top_products_per_category=_int_env("TOP_PRODUCTS_PER_CATEGORY", 3),
        log_level=_env("LOG_LEVEL", "INFO") or "INFO",
        environment=_env("ENVIRONMENT", "dev") or "dev",
        lock_table_name=_env("LOCK_TABLE_NAME", "") or "",
        lock_lease_seconds=_int_env("LOCK_LEASE_SECONDS", 7200),
        schema_version=_env("SCHEMA_VERSION", DEFAULT_SCHEMA_VERSION) or DEFAULT_SCHEMA_VERSION,
        update_catalog_schema=_bool_env("UPDATE_CATALOG_SCHEMA", False),
    )


def validate_ingestion_date(value: str) -> str:
    """Validate and return a UTC ingestion date in YYYY-MM-DD format."""

    if not isinstance(value, str) or not DATE_PATTERN.match(value):
        raise InvalidRunContextError(
            f"ingestion_date must use YYYY-MM-DD format, got {value!r}"
        )
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise InvalidRunContextError(f"Invalid ingestion_date {value!r}") from exc
    if parsed.isoformat() != value:
        raise InvalidRunContextError(f"Invalid ingestion_date {value!r}")
    return value


def validate_run_id(value: str) -> str:
    """Validate and return a run identifier."""

    if not isinstance(value, str) or not RUN_ID_PATTERN.match(value):
        raise InvalidRunContextError(
            "run_id must contain only letters, numbers, dots, underscores, or hyphens"
        )
    return value


def parse_run_context(event: Mapping[str, Any] | None) -> RunContext:
    """Extract and validate the run context from a Lambda event."""

    if not isinstance(event, Mapping):
        raise InvalidRunContextError("Lambda event must be a mapping")

    ingestion_date = event.get("ingestion_date")
    if not isinstance(ingestion_date, str):
        raise InvalidRunContextError("Missing ingestion_date in Lambda event")

    run_id = event.get("run_id")
    if run_id is not None:
        if not isinstance(run_id, str):
            raise InvalidRunContextError("run_id must be a string")
        run_id = validate_run_id(run_id)

    execution_id = event.get("pipeline_execution_id")
    if execution_id is not None and not isinstance(execution_id, str):
        raise InvalidRunContextError("pipeline_execution_id must be a string")

    return RunContext(
        ingestion_date=validate_ingestion_date(ingestion_date),
        run_id=run_id,
        pipeline_execution_id=execution_id,
    )


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(value: datetime | None = None) -> str:
    return (value or utc_now()).astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_iso_utc(value: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp into a timezone-aware UTC datetime."""

    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = f"{text[:-1]}+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
    elif isinstance(value, date):
        parsed = datetime(value.year, value.month, value.day)
    else:
        return None

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def date_partition(value: str) -> str:
    return f"ingestion_date={validate_ingestion_date(value)}"
