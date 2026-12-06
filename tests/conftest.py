"""Shared pytest fixtures and realistic DummyJSON-shaped test data."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import boto3
import pytest
from moto import mock_aws

ROOT = Path(__file__).resolve().parents[1]
LAMBDA_ROOT = ROOT / "lambdas"
for candidate in (str(LAMBDA_ROOT), str(ROOT)):
    if candidate not in sys.path:
        sys.path.insert(0, candidate)

RAW_BUCKET = "test-raw"
DATA_LAKE_BUCKET = "test-lake"
LOCK_TABLE = "test-locks"
TEST_DATE = "2026-11-23"
TEST_RUN_ID = "exec_test123456"


@pytest.fixture(autouse=True)
def pipeline_environment(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("RAW_BUCKET", RAW_BUCKET)
    monkeypatch.setenv("DATA_LAKE_BUCKET", DATA_LAKE_BUCKET)
    monkeypatch.setenv("LOCK_TABLE_NAME", LOCK_TABLE)
    monkeypatch.setenv("LOCK_LEASE_SECONDS", "7200")
    monkeypatch.setenv("LOW_STOCK_THRESHOLD", "20")
    monkeypatch.setenv("TOP_PRODUCTS_PER_CATEGORY", "2")
    monkeypatch.setenv("LOG_LEVEL", "ERROR")
    monkeypatch.setenv("ENVIRONMENT", "test")
    monkeypatch.setenv("SCHEMA_VERSION", "1.0")


@pytest.fixture
def aws():
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        for bucket in (RAW_BUCKET, DATA_LAKE_BUCKET):
            s3.create_bucket(Bucket=bucket)
        yield s3


@pytest.fixture
def lambda_context():
    return SimpleNamespace(aws_request_id="req-test-0001", function_name="test-function")


def sample_product(
    product_id: int = 1,
    *,
    title: str = "Test Phone",
    category: str = "smartphones",
    brand: str | None = "TestBrand",
    price: float = 99.99,
    discount: float = 10.0,
    rating: float = 4.5,
    stock: int = 20,
    updated_at: str = "2026-02-01T00:00:00.000Z",
) -> dict[str, Any]:
    return {
        "id": product_id,
        "title": title,
        "description": f"Description for {title}",
        "category": category,
        "price": price,
        "discountPercentage": discount,
        "rating": rating,
        "stock": stock,
        "tags": ["tag-one", "tag-two"],
        "brand": brand,
        "sku": f"SKU-{product_id:04d}",
        "weight": 5,
        "dimensions": {"width": 10.5, "height": 20.0, "depth": 2.5},
        "warrantyInformation": "1 year warranty",
        "shippingInformation": "Ships in 2 days",
        "availabilityStatus": "In Stock" if stock > 0 else "Out of Stock",
        "reviews": [
            {
                "rating": 5,
                "comment": "Do not persist reviewer data",
                "date": "2026-01-01T00:00:00.000Z",
                "reviewerName": "Test Reviewer",
                "reviewerEmail": "reviewer@example.com",
            }
        ],
        "returnPolicy": "30 days return policy",
        "minimumOrderQuantity": 1,
        "meta": {
            "createdAt": "2026-01-01T00:00:00.000Z",
            "updatedAt": updated_at,
            "barcode": f"BARCODE-{product_id:04d}",
            "qrCode": "https://example.invalid/qr",
        },
        "images": ["https://example.invalid/image.png"],
        "thumbnail": "https://example.invalid/thumb.png",
    }


def put_json(s3_client, bucket: str, key: str, value: Any) -> None:
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(value, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def get_json(s3_client, bucket: str, key: str) -> Any:
    body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(body.decode("utf-8"))


def put_raw_run(
    s3_client,
    *,
    date: str = TEST_DATE,
    run_id: str = TEST_RUN_ID,
    pages_by_category: dict[str, list[list[dict[str, Any]]]],
    categories: list[str] | None = None,
) -> None:
    for category, pages in pages_by_category.items():
        for page_number, products in enumerate(pages, start=1):
            key = (
                f"raw/products/ingestion_date={date}/run_id={run_id}/"
                f"category={category}/page_{page_number:04d}.json"
            )
            put_json(
                s3_client,
                RAW_BUCKET,
                key,
                {
                    "products": products,
                    "total": len(products),
                    "skip": 0,
                    "limit": len(products),
                },
            )

    if categories is not None:
        key = (
            f"raw/categories/ingestion_date={date}/run_id={run_id}/"
            "categories_20261123T000000Z.json"
        )
        put_json(s3_client, RAW_BUCKET, key, {"categories": categories})


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
