"""Tests for bronze -> silver validation and deduplication."""

from __future__ import annotations

import pytest

from bronze_to_silver.handler import handler as silver_handler
from common.errors import ManifestError, ValidationError
from common.keys import (
    bronze_success_key,
    silver_failure_manifest_key,
    silver_manifest_key,
    silver_products_key,
    silver_quarantine_key,
)
from common.parquet_utils import read_table_from_s3
from common.s3_utils import get_json, object_exists
from raw_to_bronze.handler import handler as bronze_handler
from tests.conftest import (
    DATA_LAKE_BUCKET,
    TEST_DATE,
    TEST_RUN_ID,
    put_raw_run,
    sample_product,
)


def _build_bronze(aws, lambda_context):
    bronze_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)


def test_silver_deduplicates_by_source_recency_and_quarantines_invalid(aws, lambda_context):
    old = sample_product(1, title="Old Phone", updated_at="2026-01-01T00:00:00.000Z")
    new = sample_product(1, title="Newest Phone", updated_at="2026-03-01T00:00:00.000Z")
    valid_no_brand = sample_product(2, title="Budget Phone", brand=None, stock=0)
    invalid_price = sample_product(3, title="Broken Price", price=-1)
    unknown_category = sample_product(4, title="Unknown Category", category="unknown-category")

    put_raw_run(
        aws,
        pages_by_category={
            "smartphones": [
                [old, valid_no_brand, invalid_price, unknown_category],
                [new],
            ]
        },
        categories=["smartphones", "laptops"],
    )
    _build_bronze(aws, lambda_context)

    summary = silver_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
    assert summary["status"] == "SUCCESS"
    assert summary["counts"]["valid_product_records"] == 2
    assert summary["counts"]["quarantine_records"] == 2
    assert summary["counts"]["duplicates_removed"] == 1
    assert summary["counts"]["category_records"] == 2

    silver_manifest = get_json(aws, DATA_LAKE_BUCKET, silver_manifest_key(TEST_DATE))
    assert silver_manifest["status"] == "SUCCESS"
    assert silver_manifest["quality"]["null_counts"]["brand"] == 1

    table = read_table_from_s3(aws, DATA_LAKE_BUCKET, silver_products_key(TEST_DATE))
    rows = table.to_pylist()
    by_id = {row["product_id"]: row for row in rows}
    assert by_id[1]["title"] == "Newest Phone"
    assert by_id[2]["brand"] is None
    assert by_id[2]["stock"] == 0
    assert all("reviewer@example.com" not in str(row) for row in rows)

    quarantine = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        f"silver/quarantine/products/ingestion_date={TEST_DATE}/part-00000.parquet",
    ).to_pylist()
    reasons = {reason for row in quarantine for reason in row["error_reasons"]}
    assert "invalid_price" in reasons
    assert "category_not_in_category_reference" in reasons


def test_silver_clean_snapshot_replaces_stale_canonical_side_tables(aws, lambda_context):
    put_raw_run(
        aws,
        pages_by_category={"smartphones": [[sample_product(1)]]},
        categories=["smartphones"],
    )
    _build_bronze(aws, lambda_context)

    # Simulate a previous snapshot whose quarantine file remained on disk.
    aws.put_object(
        Bucket=DATA_LAKE_BUCKET,
        Key=silver_quarantine_key(TEST_DATE),
        Body=b"stale",
    )

    silver_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)

    quarantine = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        silver_quarantine_key(TEST_DATE),
    ).to_pylist()
    assert quarantine == []


def test_silver_requires_bronze_success_marker(aws, lambda_context):
    put_raw_run(
        aws,
        pages_by_category={"smartphones": [[sample_product(1)]]},
        categories=["smartphones"],
    )
    _build_bronze(aws, lambda_context)
    aws.delete_object(
        Bucket=DATA_LAKE_BUCKET,
        Key=bronze_success_key(TEST_DATE, TEST_RUN_ID),
    )

    with pytest.raises(ManifestError):
        silver_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)


def test_silver_failure_does_not_replace_last_successful_snapshot(aws, lambda_context):
    bad = sample_product(10, title="Bad", price=-10, stock=-1)
    put_raw_run(
        aws,
        pages_by_category={"smartphones": [[bad]]},
        categories=["smartphones"],
    )
    _build_bronze(aws, lambda_context)

    with pytest.raises(ValidationError):
        silver_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)

    assert not object_exists(aws, DATA_LAKE_BUCKET, silver_manifest_key(TEST_DATE))
    assert object_exists(
        aws,
        DATA_LAKE_BUCKET,
        silver_failure_manifest_key(TEST_DATE, TEST_RUN_ID),
    )


def test_silver_requires_a_successful_bronze_manifest(aws, lambda_context):
    with pytest.raises(ManifestError):
        silver_handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
