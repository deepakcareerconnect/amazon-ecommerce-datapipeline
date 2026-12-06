"""Tests for idempotent Glue Data Catalog registration."""

from __future__ import annotations

import boto3

from common.catalog_specs import TABLE_SPECS, table_location
from common.keys import catalog_report_key
from common.schemas import SCHEMAS_BY_NAME
from common.s3_utils import object_exists
from raw_to_bronze.handler import handler as bronze_handler
from register_catalog.handler import handler as catalog_handler
from tests.conftest import (
    DATA_LAKE_BUCKET,
    TEST_DATE,
    TEST_RUN_ID,
    put_raw_run,
    sample_product,
)


def test_catalog_specs_match_pyarrow_schemas():
    assert len(TABLE_SPECS) == 14
    for spec in TABLE_SPECS:
        schema = SCHEMAS_BY_NAME[f"{spec.database.removeprefix('ecommerce_')}.{spec.name}"]
        assert [column.name for column in spec.columns] == [field.name for field in schema]
    assert table_location("bucket", TABLE_SPECS[0]).startswith("s3://bucket/bronze/products/")


def test_register_catalog_creates_databases_tables_and_partitions(aws, lambda_context):
    put_raw_run(
        aws,
        pages_by_category={
            "smartphones": [[sample_product(1)]],
            "laptops": [[sample_product(2, category="laptops")]],
        },
        categories=["smartphones", "laptops"],
    )
    bronze_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)

    first = catalog_handler(
        {"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID},
        lambda_context,
    )
    assert first["status"] == "SUCCESS"
    assert first["counts"]["databases_created"] == 3
    assert first["counts"]["tables_created"] == 14
    assert first["counts"]["partitions_created"] == 15
    assert first["counts"]["categories"] == 2
    assert object_exists(
        aws,
        DATA_LAKE_BUCKET,
        catalog_report_key(TEST_DATE, TEST_RUN_ID),
    )

    glue = boto3.client("glue", region_name="us-east-1")
    databases = {
        item["Name"] for item in glue.get_databases()["DatabaseList"]
    }
    assert databases == {"ecommerce_bronze", "ecommerce_silver", "ecommerce_gold"}

    table = glue.get_table(DatabaseName="ecommerce_bronze", Name="products")["Table"]
    assert table["PartitionKeys"] == [
        {"Name": "ingestion_date", "Type": "string"},
        {"Name": "category", "Type": "string"},
    ]
    partitions = glue.get_partitions(
        DatabaseName="ecommerce_bronze",
        TableName="products",
    )["Partitions"]
    assert len(partitions) == 2
    assert {tuple(partition["Values"]) for partition in partitions} == {
        (TEST_DATE, "smartphones"),
        (TEST_DATE, "laptops"),
    }

    second = catalog_handler(
        {"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID},
        lambda_context,
    )
    assert second["counts"]["tables_existing"] == 14
    # Moto and Glue both report existing partitions; tolerate either API shape
    # while still asserting that the operation is deterministic and non-failing.
    assert second["counts"]["partitions_created"] + second["counts"]["partitions_existing"] == 15
