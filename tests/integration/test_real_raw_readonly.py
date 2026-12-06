"""Opt-in read-only integration checks against the real raw bucket."""

from __future__ import annotations

import os

import boto3
import pytest

pytestmark = pytest.mark.integration


@pytest.mark.skipif(
    os.getenv("RUN_AWS_INTEGRATION") != "1",
    reason="Set RUN_AWS_INTEGRATION=1 to run read-only AWS integration checks",
)
def test_real_raw_bucket_has_expected_layout():
    region = os.getenv("AWS_REGION", "ap-south-1")
    raw_bucket = os.getenv("RAW_BUCKET", "amazon-ecommerce-raw")
    s3 = boto3.client("s3", region_name=region)

    response = s3.list_objects_v2(Bucket=raw_bucket, Prefix="raw/products/", MaxKeys=50)
    keys = [item["Key"] for item in response.get("Contents", [])]
    assert keys, f"No raw product objects found in s3://{raw_bucket}/raw/products/"
    assert all("ingestion_date=" in key and "run_id=" in key for key in keys)
    assert any(key.endswith(".json") for key in keys)
