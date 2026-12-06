"""Bronze Parquet to validated silver Parquet Lambda."""

from __future__ import annotations

import json
import logging
import math
from datetime import datetime
from typing import Any, Mapping

from common.config import (
    DEDUP_PRECEDENCE_VERSION,
    iso_utc,
    load_config,
    parse_iso_utc,
    parse_run_context,
    utc_now,
)
from common.errors import InvalidRunContextError, ManifestError, ValidationError
from common.keys import (
    bronze_manifest_prefix,
    bronze_success_key,
    silver_categories_key,
    silver_failure_manifest_key,
    silver_manifest_key,
    silver_products_key,
    silver_quality_key,
    silver_quarantine_key,
    silver_success_key,
)
from common.logging_utils import configure_logging, emit_metrics, get_logger, log_event
from common.manifests import (
    FAILED_STATUS,
    SUCCESS_STATUS,
    assert_state_payload,
    build_manifest,
    list_successful_manifests,
    write_manifest,
    write_success_marker,
)
from common.parquet_utils import read_table_from_s3, write_rows_to_s3
from common.s3_utils import get_json, get_s3_client, put_json
from common.schemas import (
    SILVER_CATEGORY_SCHEMA,
    SILVER_PRODUCT_SCHEMA,
    SILVER_QUARANTINE_SCHEMA,
)
from common.validation import (
    build_source_record_hash,
    deduplicate_products,
    normalize_product,
    quality_metrics,
)

LOGGER_NAME = "ecommerce.bronze_to_silver"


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
    raw: Any,
    raw_payload: str | None,
    source_file: str,
    source_run_id: str,
    errors: list[str],
    source_ingested_at: datetime,
    processed_at: datetime,
    source_record_hash: str | None,
) -> dict[str, Any]:
    category = raw.get("category") if isinstance(raw, Mapping) else None
    title = raw.get("title") if isinstance(raw, Mapping) else None
    return {
        "product_id": _extract_product_id(raw.get("id")) if isinstance(raw, Mapping) else None,
        "title": title if isinstance(title, str) else None,
        "category": category if isinstance(category, str) else None,
        "source_file": source_file,
        "source_run_id": source_run_id,
        "error_reasons": errors,
        "raw_payload": raw_payload,
        "source_record_hash": source_record_hash,
        "source_ingested_at": source_ingested_at,
        "processed_at": processed_at,
    }


def _write_failure_manifest(
    *,
    s3_client,
    bucket: str,
    ingestion_date: str,
    run_id: str,
    started_at: str,
    pipeline_execution_id: str | None,
    config,
    counts: Mapping[str, Any],
    errors: list[Mapping[str, Any]],
) -> None:
    try:
        manifest = build_manifest(
            layer="silver",
            ingestion_date=ingestion_date,
            run_id=run_id,
            status=FAILED_STATUS,
            started_at=started_at,
            pipeline_execution_id=pipeline_execution_id,
            schema_version=config.schema_version,
            dedup_precedence_version=DEDUP_PRECEDENCE_VERSION,
            counts=counts,
            errors=errors,
        )
        write_manifest(
            s3_client,
            bucket,
            silver_failure_manifest_key(ingestion_date, run_id),
            manifest,
        )
    except Exception:  # pragma: no cover - best effort failure metadata
        get_logger(LOGGER_NAME).exception("Unable to write silver failure manifest")


def _execute(event: Mapping[str, Any], lambda_context, config, s3_client) -> dict[str, Any]:
    started_at = iso_utc()
    run_context = parse_run_context(event)
    if not run_context.run_id:
        raise InvalidRunContextError("bronze_to_silver requires run_id")
    run_id = run_context.run_id
    processed_at = utc_now()
    pipeline_execution_id = (
        run_context.pipeline_execution_id or getattr(lambda_context, "aws_request_id", None)
    )
    logger = get_logger(LOGGER_NAME)

    manifests = list_successful_manifests(
        s3_client,
        config.data_lake_bucket,
        bronze_manifest_prefix(run_context.ingestion_date),
    )

    # A manifest is only a commit boundary when its success marker points back
    # to it. This prevents a partially committed bronze run from being consumed.
    committed_manifests: list[dict[str, Any]] = []
    for manifest in manifests:
        manifest_uri = str(manifest.get("_manifest_uri"))
        manifest_run_id = manifest.get("run_id")
        if not isinstance(manifest_run_id, str):
            log_event(
                logger,
                logging.WARNING,
                "Skipping bronze manifest without run_id",
                manifest_uri=manifest_uri,
            )
            continue
        try:
            marker = get_json(
                s3_client,
                config.data_lake_bucket,
                bronze_success_key(run_context.ingestion_date, manifest_run_id),
            )
        except Exception as exc:
            log_event(
                logger,
                logging.WARNING,
                "Skipping bronze manifest without success marker",
                manifest_uri=manifest_uri,
                error_type=type(exc).__name__,
            )
            continue
        if (
            not isinstance(marker, Mapping)
            or marker.get("status") != SUCCESS_STATUS
            or marker.get("manifest_uri") != manifest_uri
        ):
            log_event(
                logger,
                logging.WARNING,
                "Skipping bronze manifest with mismatched success marker",
                manifest_uri=manifest_uri,
            )
            continue
        committed_manifests.append(manifest)

    manifests = committed_manifests
    if not manifests:
        raise ManifestError(
            "No successfully committed bronze manifests found for "
            f"ingestion_date={run_context.ingestion_date}"
        )

    category_rows: dict[str, dict[str, Any]] = {}
    product_rows: list[dict[str, Any]] = []
    manifest_uris: list[str] = []

    for manifest in manifests:
        manifest_uri = str(manifest.get("_manifest_uri"))
        manifest_uris.append(manifest_uri)
        for output in manifest.get("outputs", []):
            dataset = output.get("dataset")
            uri = output.get("uri")
            if dataset not in {"products", "categories"} or not isinstance(uri, str):
                continue
            bucket, key = uri[5:].split("/", 1)
            table = read_table_from_s3(s3_client, bucket, key)
            rows = table.to_pylist()
            if dataset == "categories":
                for row in rows:
                    category = row.get("category")
                    if isinstance(category, str) and category.strip():
                        category_rows.setdefault(
                            category.strip(),
                            {
                                "category": category.strip(),
                                "source_run_id": row.get("source_run_id") or run_id,
                                "source_file": row.get("source_file") or manifest_uri,
                                "source_system": row.get("source_system") or "DummyJSON",
                                "source_ingested_at": parse_iso_utc(row.get("source_ingested_at"))
                                or processed_at,
                                "processed_at": processed_at,
                            },
                        )
            else:
                product_rows.extend(rows)

    known_categories = set(category_rows)
    if not known_categories:
        log_event(
            logger,
            logging.WARNING,
            "No category reference found; category membership validation is skipped",
        )

    valid_records: list[dict[str, Any]] = []
    quarantine_rows: list[dict[str, Any]] = []
    total_input_records = 0

    for row in product_rows:
        total_input_records += 1
        source_file = str(row.get("source_file") or "")
        row_run_id = str(row.get("source_run_id") or run_id)
        source_ingested_at = parse_iso_utc(row.get("source_ingested_at")) or processed_at
        raw_payload = row.get("raw_payload")
        source_record_hash = row.get("source_record_hash")

        if not isinstance(raw_payload, str) or not raw_payload:
            quarantine_rows.append(
                _quarantine_row(
                    raw=None,
                    raw_payload=None,
                    source_file=source_file,
                    source_run_id=row_run_id,
                    errors=["missing_raw_payload"],
                    source_ingested_at=source_ingested_at,
                    processed_at=processed_at,
                    source_record_hash=source_record_hash if isinstance(source_record_hash, str) else None,
                )
            )
            continue

        try:
            raw = json.loads(raw_payload)
        except json.JSONDecodeError:
            quarantine_rows.append(
                _quarantine_row(
                    raw=None,
                    raw_payload=raw_payload,
                    source_file=source_file,
                    source_run_id=row_run_id,
                    errors=["invalid_raw_payload_json"],
                    source_ingested_at=source_ingested_at,
                    processed_at=processed_at,
                    source_record_hash=source_record_hash if isinstance(source_record_hash, str) else None,
                )
            )
            continue

        normalized, errors = normalize_product(
            raw,
            source_file=source_file,
            source_run_id=row_run_id,
            source_system=str(row.get("source_system") or "DummyJSON"),
            source_ingested_at=source_ingested_at,
            processed_at=processed_at,
            known_categories=known_categories or None,
        )

        if normalized is None:
            quarantine_rows.append(
                _quarantine_row(
                    raw=raw,
                    raw_payload=raw_payload,
                    source_file=source_file,
                    source_run_id=row_run_id,
                    errors=errors,
                    source_ingested_at=source_ingested_at,
                    processed_at=processed_at,
                    source_record_hash=(
                        source_record_hash
                        if isinstance(source_record_hash, str)
                        else build_source_record_hash(raw, source_file)
                    ),
                )
            )
            continue

        valid_records.append(normalized)

    unique_records, duplicates_removed = deduplicate_products(valid_records)
    quality = quality_metrics(
        total_input_records=total_input_records,
        valid_records=unique_records,
        quarantine_records=quarantine_rows,
        duplicates_removed=duplicates_removed,
    )

    outputs: list[dict[str, Any]] = []

    # Always replace the canonical side tables. If a clean run has no quarantined
    # rows, leaving the previous quarantine file in place would make Athena show
    # stale records for this snapshot.
    written_categories = write_rows_to_s3(
        s3_client,
        config.data_lake_bucket,
        silver_categories_key(run_context.ingestion_date),
        list(category_rows.values()),
        SILVER_CATEGORY_SCHEMA,
    )
    outputs.append(
        {
            "dataset": "categories",
            "uri": written_categories["uri"],
            "etag": written_categories["etag"],
            "size": written_categories["size"],
            "rows": written_categories["rows"],
        }
    )

    written_quarantine = write_rows_to_s3(
        s3_client,
        config.data_lake_bucket,
        silver_quarantine_key(run_context.ingestion_date),
        quarantine_rows,
        SILVER_QUARANTINE_SCHEMA,
    )
    outputs.append(
        {
            "dataset": "products_quarantine",
            "uri": written_quarantine["uri"],
            "etag": written_quarantine["etag"],
            "size": written_quarantine["size"],
            "rows": written_quarantine["rows"],
        }
    )

    counts = {
        "bronze_manifests": len(manifests),
        "bronze_product_records": total_input_records,
        "valid_product_records": len(unique_records),
        "quarantine_records": len(quarantine_rows),
        "duplicates_removed": duplicates_removed,
        "category_records": len(category_rows),
    }

    if not unique_records:
        failure_manifest = build_manifest(
            layer="silver",
            ingestion_date=run_context.ingestion_date,
            run_id=run_id,
            status=FAILED_STATUS,
            started_at=started_at,
            pipeline_execution_id=pipeline_execution_id,
            schema_version=config.schema_version,
            dedup_precedence_version=DEDUP_PRECEDENCE_VERSION,
            counts=counts,
            inputs=[{"manifest_uri": uri} for uri in manifest_uris],
            outputs=outputs,
            quality=quality,
            errors=[
                {
                    "code": "NO_VALID_PRODUCT_RECORDS",
                    "message": "All bronze product records failed silver validation",
                }
            ],
        )
        write_manifest(
            s3_client,
            config.data_lake_bucket,
            silver_failure_manifest_key(run_context.ingestion_date, run_id),
            failure_manifest,
        )
        error = ValidationError("No valid product records remained after silver validation")
        error.manifest_written = True
        raise error

    written_products = write_rows_to_s3(
        s3_client,
        config.data_lake_bucket,
        silver_products_key(run_context.ingestion_date),
        unique_records,
        SILVER_PRODUCT_SCHEMA,
    )
    outputs.insert(
        0,
        {
            "dataset": "products",
            "uri": written_products["uri"],
            "etag": written_products["etag"],
            "size": written_products["size"],
            "rows": written_products["rows"],
        },
    )

    quality_written = put_json(
        s3_client,
        config.data_lake_bucket,
        silver_quality_key(run_context.ingestion_date),
        quality,
    )
    outputs.append(
        {
            "dataset": "quality_metrics",
            "uri": quality_written["uri"],
            "etag": quality_written["etag"],
            "size": quality_written["size"],
            "rows": 1,
        }
    )

    manifest = build_manifest(
        layer="silver",
        ingestion_date=run_context.ingestion_date,
        run_id=run_id,
        status=SUCCESS_STATUS,
        started_at=started_at,
        pipeline_execution_id=pipeline_execution_id,
        schema_version=config.schema_version,
        dedup_precedence_version=DEDUP_PRECEDENCE_VERSION,
        counts=counts,
        inputs=[{"manifest_uri": uri} for uri in manifest_uris],
        outputs=outputs,
        quality=quality,
    )
    manifest_key = silver_manifest_key(run_context.ingestion_date)
    manifest_written = write_manifest(
        s3_client,
        config.data_lake_bucket,
        manifest_key,
        manifest,
    )
    write_success_marker(
        s3_client,
        config.data_lake_bucket,
        silver_success_key(run_context.ingestion_date),
        manifest_written["manifest_uri"],
        manifest_written["etag"],
    )

    emit_metrics(
        {
            "ValidProductRecords": len(unique_records),
            "QuarantinedRecords": len(quarantine_rows),
            "DuplicatesRemoved": duplicates_removed,
        },
        {"Layer": "silver", "Environment": config.environment},
    )

    summary = {
        "layer": "silver",
        "status": SUCCESS_STATUS,
        "ingestion_date": run_context.ingestion_date,
        "run_id": run_id,
        "manifest_uri": manifest_written["manifest_uri"],
        "counts": counts,
        "quality": {
            "distinct_categories": quality["distinct_categories"],
            "duplicates_removed": duplicates_removed,
            "quarantine_records": len(quarantine_rows),
        },
        "outputs": [
            {"dataset": output["dataset"], "uri": output["uri"], "rows": output["rows"]}
            for output in outputs
            if output["dataset"] in {"products", "categories", "products_quarantine"}
        ],
    }
    assert_state_payload(summary)
    log_event(logger, logging.INFO, "Silver layer complete", **summary)
    return summary


def handler(event, context):
    config = load_config()
    configure_logging(config.log_level)
    logger = get_logger(LOGGER_NAME)
    s3_client = get_s3_client()

    started_at = iso_utc()
    run_context = None
    try:
        run_context = parse_run_context(event)
        return _execute(event, context, config, s3_client)
    except Exception as exc:
        if (
            run_context is not None
            and run_context.run_id
            and not getattr(exc, "manifest_written", False)
        ):
            _write_failure_manifest(
                s3_client=s3_client,
                bucket=config.data_lake_bucket,
                ingestion_date=run_context.ingestion_date,
                run_id=run_context.run_id,
                started_at=started_at,
                pipeline_execution_id=run_context.pipeline_execution_id,
                config=config,
                counts={},
                errors=[{"code": type(exc).__name__, "message": str(exc)[:500]}],
            )
        log_event(logger, logging.ERROR, "Silver layer failed", error_type=type(exc).__name__, error_message=str(exc)[:500])
        raise
