"""Idempotent Glue Data Catalog registration for the medallion lake."""

from __future__ import annotations

import logging
from typing import Any, Mapping
from urllib.parse import unquote

import boto3
from botocore.exceptions import ClientError

from common.catalog_specs import (
    DATABASES,
    TABLE_SPECS,
    TableSpec,
    partition_location,
    partition_values_for_run,
    table_location,
    tables_for_database,
)
from common.config import (
    DEDUP_PRECEDENCE_VERSION,
    iso_utc,
    load_config,
    parse_run_context,
)
from common.errors import CatalogError, InvalidRunContextError, ManifestError
from common.keys import (
    bronze_manifest_key,
    bronze_manifest_prefix,
    bronze_products_date_prefix,
    catalog_report_key,
)
from common.logging_utils import configure_logging, emit_metrics, get_logger, log_event
from common.manifests import (
    SUCCESS_STATUS,
    assert_state_payload,
    list_successful_manifests,
    read_manifest,
)
from common.s3_utils import get_s3_client, list_common_prefixes, put_json
from common.parquet_utils import read_table_from_s3

LOGGER_NAME = "ecommerce.register_catalog"

PARQUET_INPUT_FORMAT = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
PARQUET_OUTPUT_FORMAT = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
PARQUET_SERDE = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"


def _columns(spec: TableSpec) -> list[dict[str, str]]:
    return [{"Name": column.name, "Type": column.type} for column in spec.columns]


def _partition_keys(spec: TableSpec) -> list[dict[str, str]]:
    return [{"Name": name, "Type": "string"} for name in spec.partition_keys]


def _storage_descriptor(spec: TableSpec, bucket: str) -> dict[str, Any]:
    location = table_location(bucket, spec)
    return {
        "Columns": _columns(spec),
        "Location": location,
        "InputFormat": PARQUET_INPUT_FORMAT,
        "OutputFormat": PARQUET_OUTPUT_FORMAT,
        "Compressed": False,
        "NumberOfBuckets": -1,
        "SerdeInfo": {
            "SerializationLibrary": PARQUET_SERDE,
            "Parameters": {"serialization.format": "1"},
        },
        "SortColumns": [],
        "StoredAsSubDirectories": False,
    }


def _table_input(spec: TableSpec, bucket: str) -> dict[str, Any]:
    return {
        "Name": spec.name,
        "Description": spec.description,
        "StorageDescriptor": _storage_descriptor(spec, bucket),
        "PartitionKeys": _partition_keys(spec),
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {
            "classification": "parquet",
            "parquet.compression": "SNAPPY",
            "EXTERNAL": "TRUE",
            "projection.enabled": "false",
        },
    }


def _table_columns_equal(existing: Mapping[str, Any], spec: TableSpec) -> bool:
    descriptor = existing.get("StorageDescriptor", {})
    existing_columns = [
        (column.get("Name"), column.get("Type")) for column in descriptor.get("Columns", [])
    ]
    desired_columns = [(column.name, column.type) for column in spec.columns]
    existing_partitions = [
        (column.get("Name"), column.get("Type")) for column in existing.get("PartitionKeys", [])
    ]
    desired_partitions = [(name, "string") for name in spec.partition_keys]
    return existing_columns == desired_columns and existing_partitions == desired_partitions


def _ensure_database(glue_client, name: str, description: str) -> str:
    try:
        glue_client.get_database(Name=name)
        return "existing"
    except ClientError as exc:
        if not _is_glue_error(exc, "EntityNotFoundException"):
            raise
    try:
        glue_client.create_database(
            DatabaseInput={"Name": name, "Description": description}
        )
        return "created"
    except ClientError as exc:
        if _is_glue_error(exc, "AlreadyExistsException"):
            return "existing"
        raise


def _ensure_table(glue_client, spec: TableSpec, bucket: str, update_schema: bool) -> tuple[dict[str, Any], str]:
    desired = _table_input(spec, bucket)
    try:
        existing = glue_client.get_table(DatabaseName=spec.database, Name=spec.name)["Table"]
    except ClientError as exc:
        if not _is_glue_error(exc, "EntityNotFoundException"):
            raise
        glue_client.create_table(
            DatabaseName=spec.database,
            TableInput=desired,
        )
        return desired, "created"

    if update_schema and not _table_columns_equal(existing, spec):
        glue_client.update_table(
            DatabaseName=spec.database,
            TableInput=desired,
        )
        return desired, "updated"

    return existing, "existing"


def _ensure_partitions(
    glue_client,
    spec: TableSpec,
    bucket: str,
    table: Mapping[str, Any],
    partition_values: list[list[str]],
) -> tuple[int, int]:
    if not partition_values:
        return 0, 0

    base_descriptor = dict(table.get("StorageDescriptor") or _storage_descriptor(spec, bucket))
    partition_inputs = []
    for values in partition_values:
        descriptor = dict(base_descriptor)
        descriptor["Location"] = partition_location(bucket, spec, values)
        partition_inputs.append(
            {
                "Values": values,
                "StorageDescriptor": descriptor,
                "Parameters": {},
            }
        )

    created = 0
    existing = 0
    # Glue batch limits are 100 partitions per request.
    for start in range(0, len(partition_inputs), 100):
        batch = partition_inputs[start : start + 100]
        response = glue_client.batch_create_partition(
            DatabaseName=spec.database,
            TableName=spec.name,
            PartitionInputList=batch,
        )
        for error in response.get("Errors", []) or []:
            error_detail = error.get("ErrorDetail", {})
            code = str(error_detail.get("ErrorCode", ""))
            if code == "AlreadyExistsException":
                existing += 1
            else:
                raise CatalogError(
                    f"Failed to create partition for {spec.database}.{spec.name}: "
                    f"{code} {error_detail.get('ErrorMessage', '')}"
                )
        created += len(batch) - len(response.get("Errors", []) or [])
    return created, existing


def _is_glue_error(exc: ClientError, code: str) -> bool:
    return str(exc.response.get("Error", {}).get("Code", "")) == code


def _discover_categories_from_bronze_manifest(
    s3_client,
    bucket: str,
    manifest: Mapping[str, Any],
) -> set[str]:
    categories = {
        str(output["category"])
        for output in manifest.get("outputs", [])
        if output.get("dataset") == "products" and output.get("category")
    }
    if categories:
        return categories

    # Fallback for manifests produced before category metadata was included.
    for output in manifest.get("outputs", []):
        if output.get("dataset") != "categories" or not isinstance(output.get("uri"), str):
            continue
        output_bucket, key = output["uri"][5:].split("/", 1)
        table = read_table_from_s3(s3_client, output_bucket, key, columns=["category"])
        categories.update(
            str(row["category"]) for row in table.to_pylist() if row.get("category")
        )
    return categories


def _load_bronze_manifest(s3_client, bucket: str, ingestion_date: str, run_id: str) -> dict[str, Any]:
    key = bronze_manifest_key(ingestion_date, run_id)
    try:
        return read_manifest(s3_client, bucket, key)
    except Exception:
        manifests = list_successful_manifests(
            s3_client,
            bucket,
            bronze_manifest_prefix(ingestion_date),
        )
        if not manifests:
            raise ManifestError(
                f"No successful bronze manifest exists for ingestion_date={ingestion_date}"
            )
        return manifests[-1]


def _execute(event: Mapping[str, Any], lambda_context, config) -> dict[str, Any]:
    started_at = iso_utc()
    run_context = parse_run_context(event)
    if not run_context.run_id:
        raise InvalidRunContextError("register_catalog requires run_id")
    run_id = run_context.run_id
    logger = get_logger(LOGGER_NAME)

    s3_client = get_s3_client()
    glue_client = boto3.client("glue")
    manifest = _load_bronze_manifest(
        s3_client,
        config.data_lake_bucket,
        run_context.ingestion_date,
        run_id,
    )
    if manifest.get("status") != SUCCESS_STATUS:
        raise ManifestError("Bronze manifest is not successful; refusing to register catalog")

    categories = _discover_categories_from_bronze_manifest(
        s3_client,
        config.data_lake_bucket,
        manifest,
    )
    if not categories:
        category_prefix = f"{bronze_products_date_prefix(run_context.ingestion_date)}"
        for prefix in list_common_prefixes(s3_client, config.data_lake_bucket, category_prefix):
            name = unquote(prefix.rstrip("/").rsplit("category=", 1)[-1])
            if name and name != prefix:
                categories.add(name)

    database_status: dict[str, str] = {}
    table_status: dict[str, str] = {}
    partitions_created = 0
    partitions_existing = 0

    for database, description in DATABASES:
        database_status[database] = _ensure_database(glue_client, database, description)

    for spec in TABLE_SPECS:
        table, status = _ensure_table(
            glue_client,
            spec,
            config.data_lake_bucket,
            config.update_catalog_schema,
        )
        table_status[f"{spec.database}.{spec.name}"] = status
        values = partition_values_for_run(spec, run_context.ingestion_date, categories)
        created, existing = _ensure_partitions(
            glue_client,
            spec,
            config.data_lake_bucket,
            table,
            values,
        )
        partitions_created += created
        partitions_existing += existing

    counts = {
        "databases_created": sum(1 for value in database_status.values() if value == "created"),
        "databases_existing": sum(1 for value in database_status.values() if value == "existing"),
        "tables_created": sum(1 for value in table_status.values() if value == "created"),
        "tables_updated": sum(1 for value in table_status.values() if value == "updated"),
        "tables_existing": sum(1 for value in table_status.values() if value == "existing"),
        "partitions_created": partitions_created,
        "partitions_existing": partitions_existing,
        "categories": len(categories),
    }

    report = {
        "layer": "catalog",
        "status": SUCCESS_STATUS,
        "ingestion_date": run_context.ingestion_date,
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": iso_utc(),
        "bronze_manifest_uri": manifest.get("_manifest_uri")
        or f"s3://{config.data_lake_bucket}/{bronze_manifest_key(run_context.ingestion_date, run_id)}",
        "databases": database_status,
        "tables": table_status,
        "categories": sorted(categories),
        "counts": counts,
    }
    report_written = put_json(
        s3_client,
        config.data_lake_bucket,
        catalog_report_key(run_context.ingestion_date, run_id),
        report,
    )

    emit_metrics(
        {
            "TablesCreated": counts["tables_created"],
            "PartitionsCreated": partitions_created,
            "CatalogCategories": len(categories),
        },
        {"Layer": "catalog", "Environment": config.environment},
    )

    summary = {
        "layer": "catalog",
        "status": SUCCESS_STATUS,
        "ingestion_date": run_context.ingestion_date,
        "run_id": run_id,
        "report_uri": report_written["uri"],
        "counts": counts,
        "databases": database_status,
        "tables": table_status,
    }
    assert_state_payload(summary)
    log_event(logger, logging.INFO, "Catalog registration complete", **summary)
    return summary


def handler(event, context):
    config = load_config()
    configure_logging(config.log_level)
    logger = get_logger(LOGGER_NAME)
    try:
        return _execute(event, context, config)
    except Exception as exc:
        log_event(
            logger,
            logging.ERROR,
            "Catalog registration failed",
            error_type=type(exc).__name__,
            error_message=str(exc)[:500],
        )
        raise
