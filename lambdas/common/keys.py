"""Deterministic S3 key construction and raw-key parsing."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime
from typing import Any, Iterable
from urllib.parse import quote

from common.config import validate_ingestion_date, validate_run_id

_PRODUCT_KEY_PATTERN = re.compile(
    r"^raw/products/ingestion_date=(?P<date>[^/]+)/run_id=(?P<run_id>[^/]+)/"
    r"category=(?P<category>[^/]+)/(?P<filename>[^/]+)$"
)
_CATEGORY_KEY_PATTERN = re.compile(
    r"^raw/categories/ingestion_date=(?P<date>[^/]+)/run_id=(?P<run_id>[^/]+)/"
    r"(?P<filename>[^/]+)$"
)


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def sanitize_partition_value(value: str) -> str:
    """Make a value safe for a Hive-style S3 partition segment."""

    if value is None:
        return "unknown"
    text = str(value).strip()
    if not text:
        return "unknown"
    return quote(text, safe="-_.~")


def parse_raw_product_key(key: str) -> dict[str, str]:
    match = _PRODUCT_KEY_PATTERN.match(key)
    if not match:
        raise ValueError(f"Unrecognised raw product key: {key}")
    return match.groupdict()


def parse_raw_category_key(key: str) -> dict[str, str]:
    match = _CATEGORY_KEY_PATTERN.match(key)
    if not match:
        raise ValueError(f"Unrecognised raw category key: {key}")
    return match.groupdict()


def raw_products_run_prefix(ingestion_date: str, run_id: str) -> str:
    validate_ingestion_date(ingestion_date)
    validate_run_id(run_id)
    return f"raw/products/ingestion_date={ingestion_date}/run_id={run_id}/"


def raw_categories_run_prefix(ingestion_date: str, run_id: str) -> str:
    validate_ingestion_date(ingestion_date)
    validate_run_id(run_id)
    return f"raw/categories/ingestion_date={ingestion_date}/run_id={run_id}/"


def raw_products_date_prefix(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"raw/products/ingestion_date={ingestion_date}/"


def bronze_products_date_prefix(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"bronze/products/ingestion_date={ingestion_date}/"


def bronze_categories_date_prefix(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"bronze/categories/ingestion_date={ingestion_date}/"


def bronze_manifest_prefix(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"bronze/_manifests/ingestion_date={ingestion_date}/"


def bronze_manifest_key(ingestion_date: str, run_id: str) -> str:
    validate_run_id(run_id)
    return f"{bronze_manifest_prefix(ingestion_date)}run_id={run_id}.json"


def bronze_failure_manifest_key(ingestion_date: str, run_id: str) -> str:
    validate_run_id(run_id)
    return (
        f"{bronze_manifest_prefix(ingestion_date)}"
        f"failures/run_id={run_id}.json"
    )


def bronze_success_key(ingestion_date: str, run_id: str) -> str:
    validate_ingestion_date(ingestion_date)
    validate_run_id(run_id)
    return f"bronze/_SUCCESS/ingestion_date={ingestion_date}/run_id={run_id}.json"


def bronze_product_key(
    ingestion_date: str,
    category: str,
    source_key: str,
    filename_suffix: str = ".parquet",
) -> str:
    validate_ingestion_date(ingestion_date)
    category_part = sanitize_partition_value(category)
    digest = sha256_text(source_key)[:16]
    return (
        f"bronze/products/ingestion_date={ingestion_date}/"
        f"category={category_part}/part-{digest}{filename_suffix}"
    )


def bronze_category_key(
    ingestion_date: str,
    source_key: str,
    filename_suffix: str = ".parquet",
) -> str:
    validate_ingestion_date(ingestion_date)
    digest = sha256_text(source_key)[:16]
    return (
        f"bronze/categories/ingestion_date={ingestion_date}/"
        f"part-{digest}{filename_suffix}"
    )


def bronze_quarantine_key(ingestion_date: str, run_id: str) -> str:
    validate_ingestion_date(ingestion_date)
    validate_run_id(run_id)
    # Keep the Parquet file directly under the date partition so Athena does
    # not need to recurse into an extra run_id directory.
    return f"bronze/_quarantine/ingestion_date={ingestion_date}/run_id={run_id}.parquet"


def silver_manifest_key(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"silver/_manifests/ingestion_date={ingestion_date}/snapshot.json"


def silver_failure_manifest_key(ingestion_date: str, run_id: str) -> str:
    validate_ingestion_date(ingestion_date)
    validate_run_id(run_id)
    return (
        f"silver/_manifests/ingestion_date={ingestion_date}/"
        f"failures/run_id={run_id}.json"
    )


def silver_success_key(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"silver/_SUCCESS/ingestion_date={ingestion_date}.json"


def silver_products_key(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"silver/products/ingestion_date={ingestion_date}/part-00000.parquet"


def silver_categories_key(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"silver/categories/ingestion_date={ingestion_date}/part-00000.parquet"


def silver_quarantine_key(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return (
        f"silver/quarantine/products/ingestion_date={ingestion_date}/"
        "part-00000.parquet"
    )


def silver_quality_key(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"silver/_quality/ingestion_date={ingestion_date}/metrics.json"


def gold_table_key(area: str, table: str, ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"gold/{area}/{table}/ingestion_date={ingestion_date}/part-00000.parquet"


def gold_manifest_key(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"gold/_manifests/ingestion_date={ingestion_date}/snapshot.json"


def gold_failure_manifest_key(ingestion_date: str, run_id: str) -> str:
    validate_ingestion_date(ingestion_date)
    validate_run_id(run_id)
    return (
        f"gold/_manifests/ingestion_date={ingestion_date}/"
        f"failures/run_id={run_id}.json"
    )


def gold_success_key(ingestion_date: str) -> str:
    validate_ingestion_date(ingestion_date)
    return f"gold/_SUCCESS/ingestion_date={ingestion_date}.json"


def gold_report_key(ingestion_date: str, run_id: str) -> str:
    validate_ingestion_date(ingestion_date)
    validate_run_id(run_id)
    return (
        f"gold/reports/pipeline_run_summary/ingestion_date={ingestion_date}/"
        f"run_id={run_id}.json"
    )


def catalog_report_key(ingestion_date: str, run_id: str) -> str:
    validate_ingestion_date(ingestion_date)
    validate_run_id(run_id)
    return (
        f"gold/reports/catalog_registration/ingestion_date={ingestion_date}/"
        f"run_id={run_id}.json"
    )


def latest_run_id_from_objects(objects: Iterable[dict[str, Any]]) -> str | None:
    """Choose the latest run by raw object LastModified, not by run_id text."""

    latest_by_run: dict[str, datetime] = {}
    for obj in objects:
        key = obj.get("Key", "")
        match = _PRODUCT_KEY_PATTERN.match(key)
        if not match:
            continue
        run_id = match.group("run_id")
        modified = obj.get("LastModified")
        if not isinstance(modified, datetime):
            continue
        previous = latest_by_run.get(run_id)
        if previous is None or modified > previous:
            latest_by_run[run_id] = modified

    if not latest_by_run:
        return None
    return max(latest_by_run.items(), key=lambda item: item[1])[0]
