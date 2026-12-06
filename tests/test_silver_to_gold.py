"""Tests for silver -> gold analytics tables."""

from __future__ import annotations

import pytest

from bronze_to_silver.handler import handler as silver_handler
from common.errors import ManifestError
from common.keys import gold_manifest_key, gold_table_key
from common.parquet_utils import read_table_from_s3
from common.s3_utils import get_json, object_exists
from raw_to_bronze.handler import handler as bronze_handler
from silver_to_gold.handler import handler as gold_handler
from tests.conftest import (
    DATA_LAKE_BUCKET,
    TEST_DATE,
    TEST_RUN_ID,
    put_raw_run,
    sample_product,
)


def _build_silver(aws, lambda_context):
    put_raw_run(
        aws,
        pages_by_category={
            "smartphones": [
                [
                    sample_product(
                        1,
                        title="Phone One",
                        price=100.0,
                        discount=10.0,
                        stock=5,
                        rating=4.5,
                    ),
                    sample_product(
                        2,
                        title="Phone Two",
                        price=50.0,
                        discount=0.0,
                        stock=30,
                        rating=3.2,
                    ),
                ]
            ],
            "laptops": [
                [
                    sample_product(
                        3,
                        title="Laptop One",
                        category="laptops",
                        price=200.0,
                        discount=0.0,
                        stock=0,
                        rating=5.0,
                    )
                ]
            ],
        },
        categories=["smartphones", "laptops"],
    )
    bronze_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
    silver_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)


def test_gold_builds_dimensions_facts_and_analytics(aws, lambda_context):
    _build_silver(aws, lambda_context)

    summary = gold_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
    assert summary["status"] == "SUCCESS"
    assert summary["counts"] == {
        "silver_product_records": 3,
        "dim_product": 3,
        "dim_category": 2,
        "fact_inventory": 3,
        "category_metrics": 2,
        "top_expensive_products": 3,
        "low_stock_products": 2,
        "rating_analysis": 10,
        "inventory_summary": 1,
    }

    dim_product = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        gold_table_key("dimensions", "dim_product", TEST_DATE),
    ).to_pylist()
    assert len(dim_product) == 3
    assert {row["product_id"] for row in dim_product} == {1, 2, 3}
    assert all("price" not in row for row in dim_product)

    fact = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        gold_table_key("facts", "fact_inventory", TEST_DATE),
    ).to_pylist()
    by_id = {row["product_id"]: row for row in fact}
    assert by_id[1]["discounted_price"] == 90.0
    assert by_id[1]["inventory_value"] == 500.0
    assert by_id[1]["is_low_stock"] is True
    assert by_id[3]["inventory_value"] == 0.0
    assert by_id[3]["is_low_stock"] is True

    category_metrics = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        gold_table_key("analytics", "category_metrics", TEST_DATE),
    ).to_pylist()
    metrics_by_category = {row["category"]: row for row in category_metrics}
    assert metrics_by_category["smartphones"]["product_count"] == 2
    assert metrics_by_category["smartphones"]["total_inventory_value"] == 2000.0
    assert metrics_by_category["laptops"]["out_of_stock_count"] == 1

    inventory_summary = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        gold_table_key("analytics", "inventory_summary", TEST_DATE),
    ).to_pylist()
    assert len(inventory_summary) == 1
    assert inventory_summary[0]["total_products"] == 3
    assert inventory_summary[0]["total_stock"] == 35
    assert inventory_summary[0]["total_inventory_value"] == 2000.0
    assert inventory_summary[0]["low_stock_count"] == 2
    assert inventory_summary[0]["out_of_stock_count"] == 1
    assert inventory_summary[0]["distinct_categories"] == 2

    top_expensive = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        gold_table_key("analytics", "top_expensive_products", TEST_DATE),
    ).to_pylist()
    smartphones = [row for row in top_expensive if row["category"] == "smartphones"]
    assert [row["price_rank"] for row in smartphones] == [1, 2]
    assert [row["product_id"] for row in smartphones] == [1, 2]

    manifest = get_json(aws, DATA_LAKE_BUCKET, gold_manifest_key(TEST_DATE))
    assert manifest["status"] == "SUCCESS"
    assert manifest["counts"]["fact_inventory"] == 3
    assert object_exists(
        aws,
        DATA_LAKE_BUCKET,
        f"gold/reports/pipeline_run_summary/ingestion_date={TEST_DATE}/run_id={TEST_RUN_ID}.json",
    )


def test_gold_refuses_to_run_without_silver_success_marker(aws, lambda_context):
    with pytest.raises(ManifestError):
        gold_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
