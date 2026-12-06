"""Silver snapshot to analytics-ready gold tables Lambda."""

from __future__ import annotations

import logging
from collections import defaultdict
from typing import Any, Mapping

from common.config import (
    DEDUP_PRECEDENCE_VERSION,
    iso_utc,
    load_config,
    parse_run_context,
    utc_now,
)
from common.errors import InvalidRunContextError, ManifestError
from common.keys import (
    gold_failure_manifest_key,
    gold_manifest_key,
    gold_report_key,
    gold_success_key,
    gold_table_key,
    silver_manifest_key,
    silver_success_key,
)
from common.logging_utils import configure_logging, emit_metrics, get_logger, log_event
from common.manifests import (
    FAILED_STATUS,
    SUCCESS_STATUS,
    assert_state_payload,
    build_manifest,
    read_manifest,
    write_manifest,
    write_success_marker,
)
from common.parquet_utils import read_table_from_s3, write_rows_to_s3
from common.s3_utils import get_s3_client, head_object, put_json
from common.schemas import (
    CATEGORY_METRICS_SCHEMA,
    DIM_CATEGORY_SCHEMA,
    DIM_PRODUCT_SCHEMA,
    FACT_INVENTORY_SCHEMA,
    INVENTORY_SUMMARY_SCHEMA,
    LOW_STOCK_SCHEMA,
    RATING_ANALYSIS_SCHEMA,
    TOP_EXPENSIVE_SCHEMA,
)

LOGGER_NAME = "ecommerce.silver_to_gold"
RATING_BUCKETS = ("0-1", "1-2", "2-3", "3-4", "4-5")


def _category_metrics(products: list[Mapping[str, Any]], low_stock_threshold: int) -> list[dict[str, Any]]:
    grouped: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for product in products:
        grouped[str(product["category"])].append(product)

    rows: list[dict[str, Any]] = []
    for category in sorted(grouped):
        group = grouped[category]
        prices = [float(item["price"]) for item in group]
        ratings = [float(item["rating"]) for item in group]
        stocks = [int(item["stock"]) for item in group]
        inventory_values = [round(float(item["price"]) * int(item["stock"]), 2) for item in group]
        rows.append(
            {
                "category": category,
                "product_count": len(group),
                "avg_price": round(sum(prices) / len(prices), 2),
                "min_price": min(prices),
                "max_price": max(prices),
                "avg_rating": round(sum(ratings) / len(ratings), 2),
                "total_stock": sum(stocks),
                "total_inventory_value": round(sum(inventory_values), 2),
                "low_stock_count": sum(1 for item in group if int(item["stock"]) <= low_stock_threshold),
                "out_of_stock_count": sum(
                    1
                    for item in group
                    if int(item["stock"]) == 0 or item.get("availability_status") == "Out of Stock"
                ),
            }
        )
    return rows


def _top_expensive(products: list[Mapping[str, Any]], top_n: int) -> list[dict[str, Any]]:
    grouped: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for product in products:
        grouped[str(product["category"])].append(product)

    rows: list[dict[str, Any]] = []
    for category in sorted(grouped):
        ranked = sorted(
            grouped[category],
            key=lambda item: (-float(item["price"]), int(item["product_id"])),
        )
        for rank, product in enumerate(ranked[:top_n], start=1):
            rows.append(
                {
                    "category": category,
                    "price_rank": rank,
                    "product_id": int(product["product_id"]),
                    "title": str(product["title"]),
                    "brand": product.get("brand"),
                    "price": float(product["price"]),
                }
            )
    return rows


def _rating_analysis(products: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
    counts: dict[tuple[str, str], int] = defaultdict(int)
    for product in products:
        category = str(product["category"])
        rating = float(product["rating"])
        index = min(max(int(rating), 0), 4)
        counts[(category, RATING_BUCKETS[index])] += 1

    rows: list[dict[str, Any]] = []
    for category in sorted({str(item["category"]) for item in products}):
        for bucket in RATING_BUCKETS:
            rows.append(
                {
                    "category": category,
                    "rating_bucket": bucket,
                    "product_count": counts.get((category, bucket), 0),
                }
            )
    return rows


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
            layer="gold",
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
            gold_failure_manifest_key(ingestion_date, run_id),
            manifest,
        )
    except Exception:  # pragma: no cover - best effort failure metadata
        get_logger(LOGGER_NAME).exception("Unable to write gold failure manifest")


def _execute(event: Mapping[str, Any], lambda_context, config, s3_client) -> dict[str, Any]:
    started_at = iso_utc()
    run_context = parse_run_context(event)
    if not run_context.run_id:
        raise InvalidRunContextError("silver_to_gold requires run_id")
    run_id = run_context.run_id
    pipeline_execution_id = (
        run_context.pipeline_execution_id or getattr(lambda_context, "aws_request_id", None)
    )
    logger = get_logger(LOGGER_NAME)

    success_key = silver_success_key(run_context.ingestion_date)
    if head_object(s3_client, config.data_lake_bucket, success_key) is None:
        raise ManifestError(
            "Silver success marker is missing for "
            f"ingestion_date={run_context.ingestion_date}; refusing to build gold"
        )

    manifest_key = silver_manifest_key(run_context.ingestion_date)
    silver_manifest = read_manifest(s3_client, config.data_lake_bucket, manifest_key)
    silver_manifest_uri = f"s3://{config.data_lake_bucket}/{manifest_key}"
    if silver_manifest.get("status") != SUCCESS_STATUS:
        raise ManifestError("Silver manifest is not successful; refusing to build gold")

    product_outputs = [
        output
        for output in silver_manifest.get("outputs", [])
        if output.get("dataset") == "products" and isinstance(output.get("uri"), str)
    ]
    if not product_outputs:
        raise ManifestError("Silver manifest does not contain a products output")

    products: list[dict[str, Any]] = []
    for output in product_outputs:
        bucket, key = output["uri"][5:].split("/", 1)
        products.extend(read_table_from_s3(s3_client, bucket, key).to_pylist())

    if not products:
        raise ManifestError("Silver products dataset is empty; refusing to build gold")

    processed_at = utc_now()
    threshold = config.low_stock_threshold

    dim_product_rows = [
        {
            "product_id": int(product["product_id"]),
            "title": product["title"],
            "description": product.get("description"),
            "category": product["category"],
            "brand": product.get("brand"),
            "sku": product["sku"],
            "tags": product.get("tags"),
            "weight": product.get("weight"),
            "dimension_width": product.get("dimension_width"),
            "dimension_height": product.get("dimension_height"),
            "dimension_depth": product.get("dimension_depth"),
            "warranty_information": product.get("warranty_information"),
            "shipping_information": product.get("shipping_information"),
            "availability_status": product.get("availability_status"),
            "return_policy": product.get("return_policy"),
            "minimum_order_quantity": product.get("minimum_order_quantity"),
            "barcode": product.get("barcode"),
            "meta_created_at": product.get("meta_created_at"),
            "meta_updated_at": product.get("meta_updated_at"),
            "thumbnail": product.get("thumbnail"),
        }
        for product in products
    ]

    categories = sorted({str(product["category"]) for product in products})
    dim_category_rows = [
        {"category_key": category, "category_name": category}
        for category in categories
    ]

    fact_rows: list[dict[str, Any]] = []
    for product in products:
        price = float(product["price"])
        discount = float(product.get("discount_percentage") or 0.0)
        stock = int(product["stock"])
        fact_rows.append(
            {
                "product_id": int(product["product_id"]),
                "category": str(product["category"]),
                "price": price,
                "discounted_price": round(price * (1.0 - discount / 100.0), 2),
                "stock": stock,
                "inventory_value": round(price * stock, 2),
                "rating": float(product["rating"]),
                "is_low_stock": stock <= threshold,
                "availability_status": product.get("availability_status"),
                "source_run_id": str(product["source_run_id"]),
            }
        )

    category_metric_rows = _category_metrics(products, threshold)
    top_rows = _top_expensive(products, config.top_products_per_category)
    product_by_id = {int(product["product_id"]): product for product in products}
    low_stock_rows = [
        {
            "product_id": row["product_id"],
            "title": str(product_by_id[row["product_id"]]["title"]),
            "category": row["category"],
            "stock": row["stock"],
            "availability_status": row["availability_status"],
            "is_low_stock": row["is_low_stock"],
        }
        for row in sorted(
            (row for row in fact_rows if row["is_low_stock"]),
            key=lambda row: (row["stock"], row["product_id"]),
        )
    ]
    rating_rows = _rating_analysis(products)

    total_inventory_value = round(sum(row["inventory_value"] for row in fact_rows), 2)
    summary_rows = [
        {
            "total_products": len(fact_rows),
            "total_stock": sum(row["stock"] for row in fact_rows),
            "total_inventory_value": total_inventory_value,
            "low_stock_count": sum(1 for row in fact_rows if row["is_low_stock"]),
            "out_of_stock_count": sum(
                1
                for row in fact_rows
                if row["stock"] == 0 or row["availability_status"] == "Out of Stock"
            ),
            "avg_price": round(sum(row["price"] for row in fact_rows) / len(fact_rows), 2),
            "avg_rating": round(sum(row["rating"] for row in fact_rows) / len(fact_rows), 2),
            "distinct_categories": len(categories),
        }
    ]

    table_payloads = [
        ("dimensions", "dim_product", DIM_PRODUCT_SCHEMA, dim_product_rows),
        ("dimensions", "dim_category", DIM_CATEGORY_SCHEMA, dim_category_rows),
        ("facts", "fact_inventory", FACT_INVENTORY_SCHEMA, fact_rows),
        ("analytics", "category_metrics", CATEGORY_METRICS_SCHEMA, category_metric_rows),
        ("analytics", "top_expensive_products", TOP_EXPENSIVE_SCHEMA, top_rows),
        ("analytics", "low_stock_products", LOW_STOCK_SCHEMA, low_stock_rows),
        ("analytics", "rating_analysis", RATING_ANALYSIS_SCHEMA, rating_rows),
        ("analytics", "inventory_summary", INVENTORY_SUMMARY_SCHEMA, summary_rows),
    ]

    outputs: list[dict[str, Any]] = []
    for area, table_name, schema, rows in table_payloads:
        written = write_rows_to_s3(
            s3_client,
            config.data_lake_bucket,
            gold_table_key(area, table_name, run_context.ingestion_date),
            rows,
            schema,
        )
        outputs.append(
            {
                "dataset": table_name,
                "uri": written["uri"],
                "etag": written["etag"],
                "size": written["size"],
                "rows": written["rows"],
            }
        )

    report = {
        "layer": "gold",
        "ingestion_date": run_context.ingestion_date,
        "run_id": run_id,
        "generated_at": processed_at.isoformat().replace("+00:00", "Z"),
        "low_stock_threshold": threshold,
        "top_products_per_category": config.top_products_per_category,
        "silver_manifest_uri": silver_manifest_uri,
        "table_row_counts": {output["dataset"]: output["rows"] for output in outputs},
        "summary": summary_rows[0],
    }
    report_written = put_json(
        s3_client,
        config.data_lake_bucket,
        gold_report_key(run_context.ingestion_date, run_id),
        report,
    )

    counts = {
        "silver_product_records": len(products),
        "dim_product": len(dim_product_rows),
        "dim_category": len(dim_category_rows),
        "fact_inventory": len(fact_rows),
        "category_metrics": len(category_metric_rows),
        "top_expensive_products": len(top_rows),
        "low_stock_products": len(low_stock_rows),
        "rating_analysis": len(rating_rows),
        "inventory_summary": len(summary_rows),
    }
    manifest = build_manifest(
        layer="gold",
        ingestion_date=run_context.ingestion_date,
        run_id=run_id,
        status=SUCCESS_STATUS,
        started_at=started_at,
        pipeline_execution_id=pipeline_execution_id,
        schema_version=config.schema_version,
        dedup_precedence_version=DEDUP_PRECEDENCE_VERSION,
        counts=counts,
        inputs=[
            {"manifest_uri": silver_manifest_uri},
            {"success_marker_uri": f"s3://{config.data_lake_bucket}/{success_key}"},
        ],
        outputs=outputs
        + [
            {
                "dataset": "pipeline_run_summary",
                "uri": report_written["uri"],
                "etag": report_written["etag"],
                "size": report_written["size"],
                "rows": 1,
            }
        ],
        quality={"summary": summary_rows[0]},
        extra={
            "low_stock_threshold": threshold,
            "top_products_per_category": config.top_products_per_category,
        },
    )
    manifest_written = write_manifest(
        s3_client,
        config.data_lake_bucket,
        gold_manifest_key(run_context.ingestion_date),
        manifest,
    )
    write_success_marker(
        s3_client,
        config.data_lake_bucket,
        gold_success_key(run_context.ingestion_date),
        manifest_written["manifest_uri"],
        manifest_written["etag"],
    )

    emit_metrics(
        {
            "GoldProducts": len(dim_product_rows),
            "GoldCategories": len(dim_category_rows),
            "GoldLowStockProducts": len(low_stock_rows),
            "GoldInventoryValue": total_inventory_value,
        },
        {"Layer": "gold", "Environment": config.environment},
    )

    summary = {
        "layer": "gold",
        "status": SUCCESS_STATUS,
        "ingestion_date": run_context.ingestion_date,
        "run_id": run_id,
        "manifest_uri": manifest_written["manifest_uri"],
        "counts": counts,
        "outputs": [
            {"dataset": output["dataset"], "uri": output["uri"], "rows": output["rows"]}
            for output in outputs
        ],
    }
    assert_state_payload(summary)
    log_event(logger, logging.INFO, "Gold layer complete", **summary)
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
        if run_context is not None and run_context.run_id:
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
        log_event(logger, logging.ERROR, "Gold layer failed", error_type=type(exc).__name__, error_message=str(exc)[:500])
        raise
