"""PyArrow schemas for every persisted dataset.

Partition keys are intentionally not stored in Parquet files. They are
registered as Glue partition keys and supplied by Athena from the S3 path.
"""

from __future__ import annotations

import pyarrow as pa

UTC_TIMESTAMP = pa.timestamp("us", tz="UTC")

BRONZE_PRODUCT_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.int64(), nullable=True),
        pa.field("title", pa.string(), nullable=True),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_system", pa.string(), nullable=False),
        pa.field("source_ingested_at", UTC_TIMESTAMP, nullable=False),
        pa.field("processed_at", UTC_TIMESTAMP, nullable=False),
        pa.field("source_updated_at", UTC_TIMESTAMP, nullable=True),
        pa.field("source_record_hash", pa.string(), nullable=False),
        pa.field("raw_payload", pa.string(), nullable=False),
    ]
)

BRONZE_CATEGORY_SCHEMA = pa.schema(
    [
        pa.field("category", pa.string(), nullable=False),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_system", pa.string(), nullable=False),
        pa.field("source_ingested_at", UTC_TIMESTAMP, nullable=False),
        pa.field("processed_at", UTC_TIMESTAMP, nullable=False),
        pa.field("raw_payload", pa.string(), nullable=False),
    ]
)

BRONZE_QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("dataset", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("record_index", pa.int64(), nullable=True),
        pa.field("error_reasons", pa.list_(pa.string()), nullable=False),
        pa.field("raw_payload", pa.string(), nullable=True),
        pa.field("source_ingested_at", UTC_TIMESTAMP, nullable=False),
        pa.field("processed_at", UTC_TIMESTAMP, nullable=False),
    ]
)

SILVER_PRODUCT_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.int64(), nullable=False),
        pa.field("title", pa.string(), nullable=False),
        pa.field("description", pa.string(), nullable=True),
        pa.field("category", pa.string(), nullable=False),
        pa.field("brand", pa.string(), nullable=True),
        pa.field("sku", pa.string(), nullable=False),
        pa.field("tags", pa.list_(pa.string()), nullable=True),
        pa.field("price", pa.float64(), nullable=False),
        pa.field("discount_percentage", pa.float64(), nullable=False),
        pa.field("final_price", pa.float64(), nullable=False),
        pa.field("rating", pa.float64(), nullable=False),
        pa.field("stock", pa.int64(), nullable=False),
        pa.field("weight", pa.float64(), nullable=True),
        pa.field("dimension_width", pa.float64(), nullable=True),
        pa.field("dimension_height", pa.float64(), nullable=True),
        pa.field("dimension_depth", pa.float64(), nullable=True),
        pa.field("warranty_information", pa.string(), nullable=True),
        pa.field("shipping_information", pa.string(), nullable=True),
        pa.field("availability_status", pa.string(), nullable=True),
        pa.field("return_policy", pa.string(), nullable=True),
        pa.field("minimum_order_quantity", pa.int64(), nullable=True),
        pa.field("meta_created_at", UTC_TIMESTAMP, nullable=True),
        pa.field("meta_updated_at", UTC_TIMESTAMP, nullable=True),
        pa.field("barcode", pa.string(), nullable=True),
        pa.field("thumbnail", pa.string(), nullable=True),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_system", pa.string(), nullable=False),
        pa.field("source_updated_at", UTC_TIMESTAMP, nullable=True),
        pa.field("source_ingested_at", UTC_TIMESTAMP, nullable=False),
        pa.field("source_record_hash", pa.string(), nullable=False),
        pa.field("processed_at", UTC_TIMESTAMP, nullable=False),
    ]
)

SILVER_CATEGORY_SCHEMA = pa.schema(
    [
        pa.field("category", pa.string(), nullable=False),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_system", pa.string(), nullable=False),
        pa.field("source_ingested_at", UTC_TIMESTAMP, nullable=False),
        pa.field("processed_at", UTC_TIMESTAMP, nullable=False),
    ]
)

SILVER_QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.int64(), nullable=True),
        pa.field("title", pa.string(), nullable=True),
        pa.field("category", pa.string(), nullable=True),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("error_reasons", pa.list_(pa.string()), nullable=False),
        pa.field("raw_payload", pa.string(), nullable=True),
        pa.field("source_record_hash", pa.string(), nullable=True),
        pa.field("source_ingested_at", UTC_TIMESTAMP, nullable=False),
        pa.field("processed_at", UTC_TIMESTAMP, nullable=False),
    ]
)

DIM_PRODUCT_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.int64(), nullable=False),
        pa.field("title", pa.string(), nullable=False),
        pa.field("description", pa.string(), nullable=True),
        pa.field("category", pa.string(), nullable=False),
        pa.field("brand", pa.string(), nullable=True),
        pa.field("sku", pa.string(), nullable=False),
        pa.field("tags", pa.list_(pa.string()), nullable=True),
        pa.field("weight", pa.float64(), nullable=True),
        pa.field("dimension_width", pa.float64(), nullable=True),
        pa.field("dimension_height", pa.float64(), nullable=True),
        pa.field("dimension_depth", pa.float64(), nullable=True),
        pa.field("warranty_information", pa.string(), nullable=True),
        pa.field("shipping_information", pa.string(), nullable=True),
        pa.field("availability_status", pa.string(), nullable=True),
        pa.field("return_policy", pa.string(), nullable=True),
        pa.field("minimum_order_quantity", pa.int64(), nullable=True),
        pa.field("barcode", pa.string(), nullable=True),
        pa.field("meta_created_at", UTC_TIMESTAMP, nullable=True),
        pa.field("meta_updated_at", UTC_TIMESTAMP, nullable=True),
        pa.field("thumbnail", pa.string(), nullable=True),
    ]
)

DIM_CATEGORY_SCHEMA = pa.schema(
    [
        pa.field("category_key", pa.string(), nullable=False),
        pa.field("category_name", pa.string(), nullable=False),
    ]
)

FACT_INVENTORY_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.int64(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("price", pa.float64(), nullable=False),
        pa.field("discounted_price", pa.float64(), nullable=False),
        pa.field("stock", pa.int64(), nullable=False),
        pa.field("inventory_value", pa.float64(), nullable=False),
        pa.field("rating", pa.float64(), nullable=False),
        pa.field("is_low_stock", pa.bool_(), nullable=False),
        pa.field("availability_status", pa.string(), nullable=True),
        pa.field("source_run_id", pa.string(), nullable=False),
    ]
)

CATEGORY_METRICS_SCHEMA = pa.schema(
    [
        pa.field("category", pa.string(), nullable=False),
        pa.field("product_count", pa.int64(), nullable=False),
        pa.field("avg_price", pa.float64(), nullable=False),
        pa.field("min_price", pa.float64(), nullable=False),
        pa.field("max_price", pa.float64(), nullable=False),
        pa.field("avg_rating", pa.float64(), nullable=False),
        pa.field("total_stock", pa.int64(), nullable=False),
        pa.field("total_inventory_value", pa.float64(), nullable=False),
        pa.field("low_stock_count", pa.int64(), nullable=False),
        pa.field("out_of_stock_count", pa.int64(), nullable=False),
    ]
)

TOP_EXPENSIVE_SCHEMA = pa.schema(
    [
        pa.field("category", pa.string(), nullable=False),
        pa.field("price_rank", pa.int64(), nullable=False),
        pa.field("product_id", pa.int64(), nullable=False),
        pa.field("title", pa.string(), nullable=False),
        pa.field("brand", pa.string(), nullable=True),
        pa.field("price", pa.float64(), nullable=False),
    ]
)

LOW_STOCK_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.int64(), nullable=False),
        pa.field("title", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("stock", pa.int64(), nullable=False),
        pa.field("availability_status", pa.string(), nullable=True),
        pa.field("is_low_stock", pa.bool_(), nullable=False),
    ]
)

RATING_ANALYSIS_SCHEMA = pa.schema(
    [
        pa.field("category", pa.string(), nullable=False),
        pa.field("rating_bucket", pa.string(), nullable=False),
        pa.field("product_count", pa.int64(), nullable=False),
    ]
)

INVENTORY_SUMMARY_SCHEMA = pa.schema(
    [
        pa.field("total_products", pa.int64(), nullable=False),
        pa.field("total_stock", pa.int64(), nullable=False),
        pa.field("total_inventory_value", pa.float64(), nullable=False),
        pa.field("low_stock_count", pa.int64(), nullable=False),
        pa.field("out_of_stock_count", pa.int64(), nullable=False),
        pa.field("avg_price", pa.float64(), nullable=False),
        pa.field("avg_rating", pa.float64(), nullable=False),
        pa.field("distinct_categories", pa.int64(), nullable=False),
    ]
)

SCHEMAS_BY_NAME = {
    "bronze.products": BRONZE_PRODUCT_SCHEMA,
    "bronze.categories": BRONZE_CATEGORY_SCHEMA,
    "bronze.products_quarantine": BRONZE_QUARANTINE_SCHEMA,
    "silver.products": SILVER_PRODUCT_SCHEMA,
    "silver.categories": SILVER_CATEGORY_SCHEMA,
    "silver.products_quarantine": SILVER_QUARANTINE_SCHEMA,
    "gold.dim_product": DIM_PRODUCT_SCHEMA,
    "gold.dim_category": DIM_CATEGORY_SCHEMA,
    "gold.fact_inventory": FACT_INVENTORY_SCHEMA,
    "gold.category_metrics": CATEGORY_METRICS_SCHEMA,
    "gold.top_expensive_products": TOP_EXPENSIVE_SCHEMA,
    "gold.low_stock_products": LOW_STOCK_SCHEMA,
    "gold.rating_analysis": RATING_ANALYSIS_SCHEMA,
    "gold.inventory_summary": INVENTORY_SUMMARY_SCHEMA,
}
