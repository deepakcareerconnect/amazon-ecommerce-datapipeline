"""Tests for raw JSON -> bronze Parquet."""

from __future__ import annotations

import json

import pytest

import raw_to_bronze.handler as raw_handler_module
from common.errors import RawDataError
from common.keys import (
    bronze_failure_manifest_key,
    bronze_manifest_key,
    bronze_product_key,
)
from common.parquet_utils import read_table_from_s3
from common.s3_utils import get_json, object_exists
from raw_to_bronze.handler import handler
from tests.conftest import (
    DATA_LAKE_BUCKET,
    RAW_BUCKET,
    TEST_DATE,
    TEST_RUN_ID,
    put_json,
    put_raw_run,
    sample_product,
)


def _raw_etags(s3_client):
    response = s3_client.list_objects_v2(Bucket=RAW_BUCKET, Prefix="raw/")
    return {
        item["Key"]: item["ETag"]
        for item in response.get("Contents", [])
    }


def test_raw_to_bronze_builds_deterministic_partitions_and_manifest(aws, lambda_context):
    put_raw_run(
        aws,
        pages_by_category={
            "smartphones": [[sample_product(1), sample_product(2, title="Test Laptop", category="smartphones")]],
            "laptops": [[sample_product(3, title="Laptop", category="laptops")]],
        },
        categories=["smartphones", "laptops"],
    )
    raw_before = _raw_etags(aws)

    summary = handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
    assert summary["status"] == "SUCCESS"
    assert summary["counts"]["product_records"] == 3
    assert summary["counts"]["category_records"] == 2
    assert summary["counts"]["quarantined_records"] == 0

    manifest = get_json(aws, DATA_LAKE_BUCKET, bronze_manifest_key(TEST_DATE, TEST_RUN_ID))
    assert manifest["status"] == "SUCCESS"
    assert manifest["counts"]["product_records"] == 3
    assert manifest["counts"]["bronze_product_objects"] == 2
    assert manifest["outputs"]
    assert all("raw_payload" not in json.dumps(summary) for _ in [0])

    bronze_objects = aws.list_objects_v2(Bucket=DATA_LAKE_BUCKET, Prefix="bronze/products/")
    assert len(bronze_objects.get("Contents", [])) == 2

    # Re-running the same immutable raw run overwrites deterministic paths only.
    second = handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
    assert second["counts"] == summary["counts"]
    assert _raw_etags(aws) == raw_before

    product_table = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        bronze_product_key(
            TEST_DATE,
            "smartphones",
            f"raw/products/ingestion_date={TEST_DATE}/run_id={TEST_RUN_ID}/"
            "category=smartphones/page_0001.json",
        ),
    )
    rows = product_table.to_pylist()
    assert {row["product_id"] for row in rows} == {1, 2}
    assert all(row["raw_payload"] for row in rows)


def test_raw_to_bronze_retains_malformed_records_in_quarantine(aws, lambda_context):
    put_raw_run(
        aws,
        pages_by_category={"smartphones": [[sample_product(1)]]},
        categories=["smartphones"],
    )
    malformed_key = (
        f"raw/products/ingestion_date={TEST_DATE}/run_id={TEST_RUN_ID}/"
        "category=smartphones/page_0002.json"
    )
    aws.put_object(
        Bucket=RAW_BUCKET,
        Key=malformed_key,
        Body=b"{not valid json",
        ContentType="application/json",
    )
    non_object_key = (
        f"raw/products/ingestion_date={TEST_DATE}/run_id={TEST_RUN_ID}/"
        "category=smartphones/page_0003.json"
    )
    put_json(aws, RAW_BUCKET, non_object_key, {"products": [sample_product(2), "not-an-object"]})

    summary = handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
    assert summary["counts"]["product_records"] == 2
    assert summary["counts"]["quarantined_records"] == 2

    quarantine_table = read_table_from_s3(
        aws,
        DATA_LAKE_BUCKET,
        f"bronze/_quarantine/ingestion_date={TEST_DATE}/run_id={TEST_RUN_ID}.parquet",
    )
    reasons = [reason for row in quarantine_table.to_pylist() for reason in row["error_reasons"]]
    assert "invalid_json:JSONDecodeError" in reasons
    assert "record_not_object" in reasons


def test_raw_to_bronze_discovers_latest_run_when_run_id_omitted(aws, lambda_context):
    put_raw_run(
        aws,
        pages_by_category={"smartphones": [[sample_product(1)]]},
        categories=["smartphones"],
    )

    summary = handler({"ingestion_date": TEST_DATE}, lambda_context)

    assert summary["status"] == "SUCCESS"
    assert summary["run_id"] == TEST_RUN_ID


def test_failure_manifest_uses_discovered_run_id(aws, lambda_context, monkeypatch):
    put_raw_run(
        aws,
        pages_by_category={"smartphones": [[sample_product(1)]]},
        categories=["smartphones"],
    )

    def fail_execute(*args, **kwargs):
        raise RawDataError("forced failure after run discovery")

    monkeypatch.setattr(raw_handler_module, "_execute", fail_execute)

    with pytest.raises(RawDataError):
        handler({"ingestion_date": TEST_DATE}, lambda_context)

    failure = get_json(
        aws,
        DATA_LAKE_BUCKET,
        bronze_failure_manifest_key(TEST_DATE, TEST_RUN_ID),
    )
    assert failure["status"] == "FAILED"
    assert failure["run_id"] == TEST_RUN_ID


def test_raw_to_bronze_fails_when_no_product_objects(aws, lambda_context):
    with pytest.raises(RawDataError):
        handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)


def test_failed_retry_does_not_overwrite_success_manifest(aws, lambda_context):
    put_raw_run(
        aws,
        pages_by_category={"smartphones": [[sample_product(1)]]},
        categories=["smartphones"],
    )
    handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)
    success_key = bronze_manifest_key(TEST_DATE, TEST_RUN_ID)
    assert object_exists(aws, DATA_LAKE_BUCKET, success_key)

    page_key = (
        f"raw/products/ingestion_date={TEST_DATE}/run_id={TEST_RUN_ID}/"
        "category=smartphones/page_0001.json"
    )
    aws.put_object(Bucket=RAW_BUCKET, Key=page_key, Body=b"{broken")

    with pytest.raises(RawDataError):
        handler({"ingestion_date": TEST_DATE, "run_id": TEST_RUN_ID}, lambda_context)

    failure_key = bronze_failure_manifest_key(TEST_DATE, TEST_RUN_ID)
    assert get_json(aws, DATA_LAKE_BUCKET, failure_key)["status"] == "FAILED"
    assert get_json(aws, DATA_LAKE_BUCKET, success_key)["status"] == "SUCCESS"
