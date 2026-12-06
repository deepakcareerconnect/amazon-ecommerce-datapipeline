"""Raw JSON to bronze Parquet Lambda."""

from __future__ import annotations

import json
import logging
import math
from datetime import datetime
from typing import Any, Mapping

from common.config import (
    RunContext,
    load_config,
    parse_iso_utc,
    parse_run_context,
    utc_now,
    iso_utc,
)
from common.errors import RawDataError
from common.keys import (
    bronze_category_key,
    bronze_failure_manifest_key,
    bronze_manifest_key,
    bronze_product_key,
    bronze_quarantine_key,
    bronze_success_key,
    latest_run_id_from_objects,
    parse_raw_category_key,
    parse_raw_product_key,
    raw_categories_run_prefix,
    raw_products_date_prefix,
    raw_products_run_prefix,
)
from common.logging_utils import configure_logging, emit_metrics, get_logger, log_event
from common.manifests import (
    FAILED_STATUS,
    SUCCESS_STATUS,
    assert_state_payload,
    build_manifest,
    write_manifest,
    write_success_marker,
)
from common.parquet_utils import write_rows_to_s3
from common.s3_utils import (
    build_uri,
    clean_etag,
    get_bytes,
    get_s3_client,
    iter_objects,
)
from common.schemas import (
    BRONZE_CATEGORY_SCHEMA,
    BRONZE_PRODUCT_SCHEMA,
    BRONZE_QUARANTINE_SCHEMA,
)
from common.validation import build_source_record_hash, canonical_json

LOGGER_NAME = "ecommerce.raw_to_bronze"
SOURCE_SYSTEM = "DummyJSON"


def _extract_product_id(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return int(value)
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return None


def _quarantine_row(
    *,
    dataset: str,
    source_file: str,
    run_id: str,
    record_index: int | None,
    reason: str,
    raw_payload: str | None,
    source_ingested_at: datetime,
    processed_at: datetime,
) -> dict[str, Any]:
    return {
        "dataset": dataset,
        "source_file": source_file,
        "source_run_id": run_id,
        "record_index": record_index,
        "error_reasons": [reason],
        "raw_payload": raw_payload,
        "source_ingested_at": source_ingested_at,
        "processed_at": processed_at,
    }


def _write_failure_manifest(
    *,
    s3_client,
    bucket: str,
    run_context,
    started_at: str,
    counts: Mapping[str, Any],
    errors: list[Mapping[str, Any]],
    config,
) -> None:
    try:
        manifest = build_manifest(
            layer="bronze",
            ingestion_date=run_context.ingestion_date,
            run_id=run_context.run_id or "unknown",
            status=FAILED_STATUS,
            started_at=started_at,
            pipeline_execution_id=run_context.pipeline_execution_id,
            schema_version=config.schema_version,
            counts=counts,
            errors=errors,
        )
        key = bronze_failure_manifest_key(
            run_context.ingestion_date,
            run_context.run_id or "unknown",
        )
        write_manifest(s3_client, bucket, key, manifest)
    except Exception:  # pragma: no cover - best effort failure metadata
        get_logger(LOGGER_NAME).exception("Unable to write bronze failure manifest")


def _resolve_run_context(event: Mapping[str, Any], config, s3_client) -> RunContext:
    """Resolve the run before processing so failures use the real run ID."""

    run_context = parse_run_context(event)
    if run_context.run_id:
        return run_context

    date_prefix = raw_products_date_prefix(run_context.ingestion_date)
    date_objects = list(iter_objects(s3_client, config.raw_bucket, date_prefix, suffix=".json"))
    run_id = latest_run_id_from_objects(date_objects)
    if not run_id:
        raise RawDataError(
            f"No raw product objects found under s3://{config.raw_bucket}/{date_prefix}"
        )
    resolved = RunContext(
        ingestion_date=run_context.ingestion_date,
        run_id=run_id,
        pipeline_execution_id=run_context.pipeline_execution_id,
    )
    log_event(
        get_logger(LOGGER_NAME),
        logging.INFO,
        "Discovered raw run",
        ingestion_date=resolved.ingestion_date,
        run_id=run_id,
    )
    return resolved


def _execute(
    event: Mapping[str, Any],
    lambda_context,
    config,
    s3_client,
    run_context: RunContext | None = None,
) -> dict[str, Any]:
    started_at = iso_utc()
    run_context = run_context or parse_run_context(event)
    logger = get_logger(LOGGER_NAME)
    processed_at = utc_now()
    pipeline_execution_id = (
        run_context.pipeline_execution_id or getattr(lambda_context, "aws_request_id", None)
    )

    run_id = run_context.run_id
    if not run_id:
        raise RawDataError("raw_to_bronze requires a resolved run_id")
    assert run_id is not None

    product_objects = list(
        iter_objects(
            s3_client,
            config.raw_bucket,
            raw_products_run_prefix(run_context.ingestion_date, run_id),
            suffix=".json",
        )
    )
    category_objects = list(
        iter_objects(
            s3_client,
            config.raw_bucket,
            raw_categories_run_prefix(run_context.ingestion_date, run_id),
            suffix=".json",
        )
    )

    if not product_objects:
        raise RawDataError(
            f"No raw product JSON objects found for ingestion_date={run_context.ingestion_date}, run_id={run_id}"
        )

    inputs: list[dict[str, Any]] = []
    outputs: list[dict[str, Any]] = []
    quarantine_rows: list[dict[str, Any]] = []
    product_records = 0
    category_records = 0
    bronze_product_objects = 0
    bronze_category_objects = 0

    for obj in product_objects:
        source_key = obj["Key"]
        source_uri = build_uri(config.raw_bucket, source_key)
        source_ingested_at = parse_iso_utc(obj.get("LastModified")) or processed_at
        inputs.append(
            {
                "dataset": "products",
                "uri": source_uri,
                "etag": clean_etag(obj.get("ETag")),
                "size": obj.get("Size"),
                "last_modified": iso_utc(source_ingested_at),
            }
        )

        try:
            raw_text = get_bytes(s3_client, config.raw_bucket, source_key).decode("utf-8")
            payload = json.loads(raw_text)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            quarantine_rows.append(
                _quarantine_row(
                    dataset="products",
                    source_file=source_uri,
                    run_id=run_id,
                    record_index=None,
                    reason=f"invalid_json:{type(exc).__name__}",
                    raw_payload=source_uri,
                    source_ingested_at=source_ingested_at,
                    processed_at=processed_at,
                )
            )
            log_event(logger, logging.WARNING, "Skipped malformed raw JSON", source_file=source_uri)
            continue

        products = payload.get("products") if isinstance(payload, Mapping) else payload
        if not isinstance(products, list):
            quarantine_rows.append(
                _quarantine_row(
                    dataset="products",
                    source_file=source_uri,
                    run_id=run_id,
                    record_index=None,
                    reason="products_field_not_list",
                    raw_payload=raw_text,
                    source_ingested_at=source_ingested_at,
                    processed_at=processed_at,
                )
            )
            continue

        key_details = parse_raw_product_key(source_key)
        category = key_details["category"]
        rows: list[dict[str, Any]] = []
        for index, product in enumerate(products):
            if not isinstance(product, Mapping):
                quarantine_rows.append(
                    _quarantine_row(
                        dataset="products",
                        source_file=source_uri,
                        run_id=run_id,
                        record_index=index,
                        reason="record_not_object",
                        raw_payload=canonical_json(product),
                        source_ingested_at=source_ingested_at,
                        processed_at=processed_at,
                    )
                )
                continue

            raw_payload = canonical_json(product)
            title = product.get("title") if isinstance(product.get("title"), str) else None
            meta = product.get("meta") if isinstance(product.get("meta"), Mapping) else {}
            rows.append(
                {
                    "product_id": _extract_product_id(product.get("id")),
                    "title": title,
                    "source_run_id": run_id,
                    "source_file": source_uri,
                    "source_system": SOURCE_SYSTEM,
                    "source_ingested_at": source_ingested_at,
                    "processed_at": processed_at,
                    "source_updated_at": parse_iso_utc(meta.get("updatedAt")),
                    "source_record_hash": build_source_record_hash(product, source_uri),
                    "raw_payload": raw_payload,
                }
            )

        if rows:
            target_key = bronze_product_key(run_context.ingestion_date, category, source_key)
            written = write_rows_to_s3(
                s3_client,
                config.data_lake_bucket,
                target_key,
                rows,
                BRONZE_PRODUCT_SCHEMA,
            )
            product_records += len(rows)
            bronze_product_objects += 1
            outputs.append(
                {
                    "dataset": "products",
                    "category": category,
                    "uri": written["uri"],
                    "etag": written["etag"],
                    "size": written["size"],
                    "rows": len(rows),
                }
            )

    for obj in category_objects:
        source_key = obj["Key"]
        source_uri = build_uri(config.raw_bucket, source_key)
        source_ingested_at = parse_iso_utc(obj.get("LastModified")) or processed_at
        inputs.append(
            {
                "dataset": "categories",
                "uri": source_uri,
                "etag": clean_etag(obj.get("ETag")),
                "size": obj.get("Size"),
                "last_modified": iso_utc(source_ingested_at),
            }
        )

        try:
            raw_text = get_bytes(s3_client, config.raw_bucket, source_key).decode("utf-8")
            payload = json.loads(raw_text)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            quarantine_rows.append(
                _quarantine_row(
                    dataset="categories",
                    source_file=source_uri,
                    run_id=run_id,
                    record_index=None,
                    reason=f"invalid_json:{type(exc).__name__}",
                    raw_payload=source_uri,
                    source_ingested_at=source_ingested_at,
                    processed_at=processed_at,
                )
            )
            continue

        categories = payload.get("categories") if isinstance(payload, Mapping) else payload
        if not isinstance(categories, list):
            quarantine_rows.append(
                _quarantine_row(
                    dataset="categories",
                    source_file=source_uri,
                    run_id=run_id,
                    record_index=None,
                    reason="categories_field_not_list",
                    raw_payload=raw_text,
                    source_ingested_at=source_ingested_at,
                    processed_at=processed_at,
                )
            )
            continue

        # Validate the key only after the payload is known to be structurally usable.
        parse_raw_category_key(source_key)
        category_rows: list[dict[str, Any]] = []
        for index, category in enumerate(categories):
            if isinstance(category, str):
                category_value = category
                raw_category_payload = json.dumps(category, ensure_ascii=False)
            elif isinstance(category, Mapping):
                category_value = category.get("slug") or category.get("name")
                raw_category_payload = canonical_json(category)
            else:
                category_value = None
                raw_category_payload = canonical_json(category)

            if not isinstance(category_value, str) or not category_value.strip():
                quarantine_rows.append(
                    _quarantine_row(
                        dataset="categories",
                        source_file=source_uri,
                        run_id=run_id,
                        record_index=index,
                        reason="invalid_category_value",
                        raw_payload=raw_category_payload,
                        source_ingested_at=source_ingested_at,
                        processed_at=processed_at,
                    )
                )
                continue

            category_rows.append(
                {
                    "category": category_value.strip(),
                    "source_run_id": run_id,
                    "source_file": source_uri,
                    "source_system": SOURCE_SYSTEM,
                    "source_ingested_at": source_ingested_at,
                    "processed_at": processed_at,
                    "raw_payload": raw_category_payload,
                }
            )

        if category_rows:
            target_key = bronze_category_key(run_context.ingestion_date, source_key)
            written = write_rows_to_s3(
                s3_client,
                config.data_lake_bucket,
                target_key,
                category_rows,
                BRONZE_CATEGORY_SCHEMA,
            )
            category_records += len(category_rows)
            bronze_category_objects += 1
            outputs.append(
                {
                    "dataset": "categories",
                    "uri": written["uri"],
                    "etag": written["etag"],
                    "size": written["size"],
                    "rows": len(category_rows),
                }
            )

    quarantine_uri = None
    if quarantine_rows:
        quarantine_key = bronze_quarantine_key(run_context.ingestion_date, run_id)
        written = write_rows_to_s3(
            s3_client,
            config.data_lake_bucket,
            quarantine_key,
            quarantine_rows,
            BRONZE_QUARANTINE_SCHEMA,
        )
        quarantine_uri = written["uri"]
        outputs.append(
            {
                "dataset": "products_quarantine",
                "uri": written["uri"],
                "etag": written["etag"],
                "size": written["size"],
                "rows": len(quarantine_rows),
            }
        )

    counts = {
        "raw_product_objects": len(product_objects),
        "raw_category_objects": len(category_objects),
        "product_records": product_records,
        "category_records": category_records,
        "quarantined_records": len(quarantine_rows),
        "bronze_product_objects": bronze_product_objects,
        "bronze_category_objects": bronze_category_objects,
    }

    if product_records == 0:
        errors = [{"code": "NO_VALID_PRODUCT_RECORDS", "message": "No structurally valid product records"}]
        manifest = build_manifest(
            layer="bronze",
            ingestion_date=run_context.ingestion_date,
            run_id=run_id,
            status=FAILED_STATUS,
            started_at=started_at,
            pipeline_execution_id=pipeline_execution_id,
            schema_version=config.schema_version,
            counts=counts,
            inputs=inputs,
            outputs=outputs,
            quality={"quarantine_uri": quarantine_uri},
            errors=errors,
        )
        manifest_key = bronze_failure_manifest_key(run_context.ingestion_date, run_id)
        write_manifest(s3_client, config.data_lake_bucket, manifest_key, manifest)
        error = RawDataError("No structurally valid product records were found in the raw run")
        error.manifest_written = True
        raise error

    manifest = build_manifest(
        layer="bronze",
        ingestion_date=run_context.ingestion_date,
        run_id=run_id,
        status=SUCCESS_STATUS,
        started_at=started_at,
        pipeline_execution_id=pipeline_execution_id,
        schema_version=config.schema_version,
        counts=counts,
        inputs=inputs,
        outputs=outputs,
        quality={"quarantine_uri": quarantine_uri},
        extra={"source_system": SOURCE_SYSTEM},
    )
    manifest_key = bronze_manifest_key(run_context.ingestion_date, run_id)
    manifest_written = write_manifest(s3_client, config.data_lake_bucket, manifest_key, manifest)
    write_success_marker(
        s3_client,
        config.data_lake_bucket,
        bronze_success_key(run_context.ingestion_date, run_id),
        manifest_written["manifest_uri"],
        manifest_written["etag"],
    )

    emit_metrics(
        {
            "ProductRecords": product_records,
            "CategoryRecords": category_records,
            "QuarantinedRecords": len(quarantine_rows),
        },
        {"Layer": "bronze", "Environment": config.environment},
    )

    summary = {
        "layer": "bronze",
        "status": SUCCESS_STATUS,
        "ingestion_date": run_context.ingestion_date,
        "run_id": run_id,
        "manifest_uri": manifest_written["manifest_uri"],
        "counts": counts,
        "quarantine_uri": quarantine_uri,
        "outputs": [
            {"dataset": output["dataset"], "uri": output["uri"], "rows": output["rows"]}
            for output in outputs
        ],
    }
    assert_state_payload(summary)
    log_event(logger, logging.INFO, "Bronze layer complete", **summary)
    return summary


def handler(event, context):
    config = load_config()
    configure_logging(config.log_level)
    logger = get_logger(LOGGER_NAME)
    s3_client = get_s3_client()

    started_at = iso_utc()
    run_context = None
    try:
        run_context = _resolve_run_context(event, config, s3_client)
        return _execute(event, context, config, s3_client, run_context=run_context)
    except Exception as exc:
        if run_context is not None and not getattr(exc, "manifest_written", False):
            _write_failure_manifest(
                s3_client=s3_client,
                bucket=config.data_lake_bucket,
                run_context=run_context,
                started_at=started_at,
                counts={},
                errors=[{"code": type(exc).__name__, "message": str(exc)[:500]}],
                config=config,
            )
        log_event(logger, logging.ERROR, "Bronze layer failed", error_type=type(exc).__name__, error_message=str(exc)[:500])
        raise
