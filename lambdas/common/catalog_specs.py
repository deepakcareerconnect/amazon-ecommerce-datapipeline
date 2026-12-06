"""Glue Data Catalog table definitions kept next to the PyArrow schemas.

The DDL is intentionally represented as data so the registration Lambda can
create missing databases/tables and register partitions idempotently without
requiring an Athena DDL statement or a crawler.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from common.keys import sanitize_partition_value


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    type: str


@dataclass(frozen=True)
class TableSpec:
    database: str
    name: str
    location_suffix: str
    columns: tuple[ColumnSpec, ...]
    partition_keys: tuple[str, ...] = ("ingestion_date",)
    description: str = ""


DATABASES: tuple[tuple[str, str], ...] = (
    ("ecommerce_bronze", "Immutable raw-aligned product and category records."),
    ("ecommerce_silver", "Validated, normalised and deduplicated daily snapshot."),
    ("ecommerce_gold", "Analytics-ready dimensions, facts, and aggregates."),
)

_BRONZE_PRODUCT_COLUMNS = (
    ColumnSpec("product_id", "bigint"),
    ColumnSpec("title", "string"),
    ColumnSpec("source_run_id", "string"),
    ColumnSpec("source_file", "string"),
    ColumnSpec("source_system", "string"),
    ColumnSpec("source_ingested_at", "timestamp"),
    ColumnSpec("processed_at", "timestamp"),
    ColumnSpec("source_updated_at", "timestamp"),
    ColumnSpec("source_record_hash", "string"),
    ColumnSpec("raw_payload", "string"),
)

_BRONZE_CATEGORY_COLUMNS = (
    ColumnSpec("category", "string"),
    ColumnSpec("source_run_id", "string"),
    ColumnSpec("source_file", "string"),
    ColumnSpec("source_system", "string"),
    ColumnSpec("source_ingested_at", "timestamp"),
    ColumnSpec("processed_at", "timestamp"),
    ColumnSpec("raw_payload", "string"),
)

_BRONZE_QUARANTINE_COLUMNS = (
    ColumnSpec("dataset", "string"),
    ColumnSpec("source_file", "string"),
    ColumnSpec("source_run_id", "string"),
    ColumnSpec("record_index", "bigint"),
    ColumnSpec("error_reasons", "array<string>"),
    ColumnSpec("raw_payload", "string"),
    ColumnSpec("source_ingested_at", "timestamp"),
    ColumnSpec("processed_at", "timestamp"),
)

_SILVER_PRODUCT_COLUMNS = (
    ColumnSpec("product_id", "bigint"),
    ColumnSpec("title", "string"),
    ColumnSpec("description", "string"),
    ColumnSpec("category", "string"),
    ColumnSpec("brand", "string"),
    ColumnSpec("sku", "string"),
    ColumnSpec("tags", "array<string>"),
    ColumnSpec("price", "double"),
    ColumnSpec("discount_percentage", "double"),
    ColumnSpec("final_price", "double"),
    ColumnSpec("rating", "double"),
    ColumnSpec("stock", "bigint"),
    ColumnSpec("weight", "double"),
    ColumnSpec("dimension_width", "double"),
    ColumnSpec("dimension_height", "double"),
    ColumnSpec("dimension_depth", "double"),
    ColumnSpec("warranty_information", "string"),
    ColumnSpec("shipping_information", "string"),
    ColumnSpec("availability_status", "string"),
    ColumnSpec("return_policy", "string"),
    ColumnSpec("minimum_order_quantity", "bigint"),
    ColumnSpec("meta_created_at", "timestamp"),
    ColumnSpec("meta_updated_at", "timestamp"),
    ColumnSpec("barcode", "string"),
    ColumnSpec("thumbnail", "string"),
    ColumnSpec("source_run_id", "string"),
    ColumnSpec("source_file", "string"),
    ColumnSpec("source_system", "string"),
    ColumnSpec("source_updated_at", "timestamp"),
    ColumnSpec("source_ingested_at", "timestamp"),
    ColumnSpec("source_record_hash", "string"),
    ColumnSpec("processed_at", "timestamp"),
)

_SILVER_CATEGORY_COLUMNS = (
    ColumnSpec("category", "string"),
    ColumnSpec("source_run_id", "string"),
    ColumnSpec("source_file", "string"),
    ColumnSpec("source_system", "string"),
    ColumnSpec("source_ingested_at", "timestamp"),
    ColumnSpec("processed_at", "timestamp"),
)

_SILVER_QUARANTINE_COLUMNS = (
    ColumnSpec("product_id", "bigint"),
    ColumnSpec("title", "string"),
    ColumnSpec("category", "string"),
    ColumnSpec("source_file", "string"),
    ColumnSpec("source_run_id", "string"),
    ColumnSpec("error_reasons", "array<string>"),
    ColumnSpec("raw_payload", "string"),
    ColumnSpec("source_record_hash", "string"),
    ColumnSpec("source_ingested_at", "timestamp"),
    ColumnSpec("processed_at", "timestamp"),
)

TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        "ecommerce_bronze",
        "products",
        "bronze/products/",
        _BRONZE_PRODUCT_COLUMNS,
        ("ingestion_date", "category"),
        "Raw-aligned product records as Parquet, partitioned by ingestion date and category.",
    ),
    TableSpec(
        "ecommerce_bronze",
        "categories",
        "bronze/categories/",
        _BRONZE_CATEGORY_COLUMNS,
        ("ingestion_date",),
        "Raw category values as Parquet, partitioned by ingestion date.",
    ),
    TableSpec(
        "ecommerce_bronze",
        "products_quarantine",
        "bronze/_quarantine/",
        _BRONZE_QUARANTINE_COLUMNS,
        ("ingestion_date",),
        "Structurally invalid raw records retained for investigation.",
    ),
    TableSpec(
        "ecommerce_silver",
        "products",
        "silver/products/",
        _SILVER_PRODUCT_COLUMNS,
        ("ingestion_date",),
        "Validated, normalised, deduplicated daily product snapshot.",
    ),
    TableSpec(
        "ecommerce_silver",
        "categories",
        "silver/categories/",
        _SILVER_CATEGORY_COLUMNS,
        ("ingestion_date",),
        "Cleaned category reference for the daily snapshot.",
    ),
    TableSpec(
        "ecommerce_silver",
        "products_quarantine",
        "silver/quarantine/products/",
        _SILVER_QUARANTINE_COLUMNS,
        ("ingestion_date",),
        "Records that failed silver business validation.",
    ),
    TableSpec(
        "ecommerce_gold",
        "dim_product",
        "gold/dimensions/dim_product/",
        (
            ColumnSpec("product_id", "bigint"),
            ColumnSpec("title", "string"),
            ColumnSpec("description", "string"),
            ColumnSpec("category", "string"),
            ColumnSpec("brand", "string"),
            ColumnSpec("sku", "string"),
            ColumnSpec("tags", "array<string>"),
            ColumnSpec("weight", "double"),
            ColumnSpec("dimension_width", "double"),
            ColumnSpec("dimension_height", "double"),
            ColumnSpec("dimension_depth", "double"),
            ColumnSpec("warranty_information", "string"),
            ColumnSpec("shipping_information", "string"),
            ColumnSpec("availability_status", "string"),
            ColumnSpec("return_policy", "string"),
            ColumnSpec("minimum_order_quantity", "bigint"),
            ColumnSpec("barcode", "string"),
            ColumnSpec("meta_created_at", "timestamp"),
            ColumnSpec("meta_updated_at", "timestamp"),
            ColumnSpec("thumbnail", "string"),
        ),
        ("ingestion_date",),
        "Descriptive product dimension. Measures intentionally live in fact_inventory.",
    ),
    TableSpec(
        "ecommerce_gold",
        "dim_category",
        "gold/dimensions/dim_category/",
        (ColumnSpec("category_key", "string"), ColumnSpec("category_name", "string")),
        ("ingestion_date",),
        "Category dimension.",
    ),
    TableSpec(
        "ecommerce_gold",
        "fact_inventory",
        "gold/facts/fact_inventory/",
        (
            ColumnSpec("product_id", "bigint"),
            ColumnSpec("category", "string"),
            ColumnSpec("price", "double"),
            ColumnSpec("discounted_price", "double"),
            ColumnSpec("stock", "bigint"),
            ColumnSpec("inventory_value", "double"),
            ColumnSpec("rating", "double"),
            ColumnSpec("is_low_stock", "boolean"),
            ColumnSpec("availability_status", "string"),
            ColumnSpec("source_run_id", "string"),
        ),
        ("ingestion_date",),
        "One row per product per daily snapshot with price, stock, rating and inventory measures.",
    ),
    TableSpec(
        "ecommerce_gold",
        "category_metrics",
        "gold/analytics/category_metrics/",
        (
            ColumnSpec("category", "string"),
            ColumnSpec("product_count", "bigint"),
            ColumnSpec("avg_price", "double"),
            ColumnSpec("min_price", "double"),
            ColumnSpec("max_price", "double"),
            ColumnSpec("avg_rating", "double"),
            ColumnSpec("total_stock", "bigint"),
            ColumnSpec("total_inventory_value", "double"),
            ColumnSpec("low_stock_count", "bigint"),
            ColumnSpec("out_of_stock_count", "bigint"),
        ),
        ("ingestion_date",),
        "Category-level inventory and pricing aggregates.",
    ),
    TableSpec(
        "ecommerce_gold",
        "top_expensive_products",
        "gold/analytics/top_expensive_products/",
        (
            ColumnSpec("category", "string"),
            ColumnSpec("price_rank", "bigint"),
            ColumnSpec("product_id", "bigint"),
            ColumnSpec("title", "string"),
            ColumnSpec("brand", "string"),
            ColumnSpec("price", "double"),
        ),
        ("ingestion_date",),
        "Top N most expensive products per category with deterministic tie-breaking.",
    ),
    TableSpec(
        "ecommerce_gold",
        "low_stock_products",
        "gold/analytics/low_stock_products/",
        (
            ColumnSpec("product_id", "bigint"),
            ColumnSpec("title", "string"),
            ColumnSpec("category", "string"),
            ColumnSpec("stock", "bigint"),
            ColumnSpec("availability_status", "string"),
            ColumnSpec("is_low_stock", "boolean"),
        ),
        ("ingestion_date",),
        "Products flagged as low stock or out of stock.",
    ),
    TableSpec(
        "ecommerce_gold",
        "rating_analysis",
        "gold/analytics/rating_analysis/",
        (
            ColumnSpec("category", "string"),
            ColumnSpec("rating_bucket", "string"),
            ColumnSpec("product_count", "bigint"),
        ),
        ("ingestion_date",),
        "Product count by category and rating bucket.",
    ),
    TableSpec(
        "ecommerce_gold",
        "inventory_summary",
        "gold/analytics/inventory_summary/",
        (
            ColumnSpec("total_products", "bigint"),
            ColumnSpec("total_stock", "bigint"),
            ColumnSpec("total_inventory_value", "double"),
            ColumnSpec("low_stock_count", "bigint"),
            ColumnSpec("out_of_stock_count", "bigint"),
            ColumnSpec("avg_price", "double"),
            ColumnSpec("avg_rating", "double"),
            ColumnSpec("distinct_categories", "bigint"),
        ),
        ("ingestion_date",),
        "Single-row daily inventory and catalogue summary.",
    ),
)


def get_table_spec(database: str, name: str) -> TableSpec:
    for spec in TABLE_SPECS:
        if spec.database == database and spec.name == name:
            return spec
    raise KeyError(f"Unknown table {database}.{name}")


def tables_for_database(database: str) -> tuple[TableSpec, ...]:
    return tuple(spec for spec in TABLE_SPECS if spec.database == database)


def table_location(bucket: str, spec: TableSpec) -> str:
    return f"s3://{bucket}/{spec.location_suffix.lstrip('/')}"


def partition_location(
    bucket: str,
    spec: TableSpec,
    values: Iterable[str],
) -> str:
    base = table_location(bucket, spec).rstrip("/")
    parts = [
        f"{key}={sanitize_partition_value(value)}"
        for key, value in zip(spec.partition_keys, values, strict=True)
    ]
    return f"{base}/{'/'.join(parts)}/"


def partition_values_for_run(
    spec: TableSpec,
    ingestion_date: str,
    categories: Iterable[str],
) -> list[list[str]]:
    if spec.partition_keys == ("ingestion_date", "category"):
        return [[ingestion_date, category] for category in sorted(set(categories))]
    return [[ingestion_date]]
