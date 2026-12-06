"""Unit tests for shared helpers."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from common.config import parse_run_context, validate_ingestion_date
from common.errors import PayloadTooLargeError
from common.keys import (
    latest_run_id_from_objects,
    parse_raw_product_key,
    sanitize_partition_value,
)
from common.manifests import assert_state_payload
from common.validation import (
    build_source_record_hash,
    deduplicate_products,
    normalize_product,
)

from tests.conftest import sample_product


def test_run_context_validation():
    context = parse_run_context({"ingestion_date": "2026-11-23", "run_id": "exec_abc"})
    assert context.ingestion_date == "2026-11-23"
    assert context.run_id == "exec_abc"
    assert context.lock_key == "snapshot#2026-11-23"

    with pytest.raises(Exception):
        validate_ingestion_date("2026-13-01")
    with pytest.raises(Exception):
        parse_run_context({"ingestion_date": "2026-11-23", "run_id": "../bad"})


def test_raw_key_parse_and_partition_sanitisation():
    parsed = parse_raw_product_key(
        "raw/products/ingestion_date=2026-11-23/run_id=exec_1/"
        "category=home-decoration/page_0001.json"
    )
    assert parsed["category"] == "home-decoration"
    assert parsed["run_id"] == "exec_1"
    assert sanitize_partition_value("home decoration") == "home%20decoration"


def test_latest_run_uses_last_modified_not_lexicographic_run_id():
    objects = [
        {
            "Key": "raw/products/ingestion_date=2026-11-23/run_id=zzz/category=a/page_0001.json",
            "LastModified": datetime(2026, 1, 1, tzinfo=timezone.utc),
        },
        {
            "Key": "raw/products/ingestion_date=2026-11-23/run_id=aaa/category=a/page_0001.json",
            "LastModified": datetime(2026, 2, 1, tzinfo=timezone.utc),
        },
    ]
    assert latest_run_id_from_objects(objects) == "aaa"


def test_product_normalisation_and_source_hash():
    product = sample_product()
    normalized, errors = normalize_product(
        product,
        source_file="s3://test-raw/raw/products/x.json",
        source_run_id="exec_1",
        source_system="DummyJSON",
        source_ingested_at=datetime(2026, 11, 23, tzinfo=timezone.utc),
        processed_at=datetime(2026, 11, 23, tzinfo=timezone.utc),
        known_categories={"smartphones"},
    )
    assert errors == []
    assert normalized is not None
    assert normalized["product_id"] == 1
    assert normalized["final_price"] == 89.99
    assert normalized["brand"] == "TestBrand"
    assert normalized["source_updated_at"] == datetime(2026, 2, 1, tzinfo=timezone.utc)
    assert build_source_record_hash(product, "s3://test-raw/raw/products/x.json") == normalized[
        "source_record_hash"
    ]


def test_product_validation_quarantine_reasons():
    product = sample_product(price=-1, category="unknown-category", stock=-2)
    normalized, errors = normalize_product(
        product,
        source_file="s3://test-raw/raw/products/x.json",
        source_run_id="exec_1",
        source_system="DummyJSON",
        source_ingested_at=datetime(2026, 11, 23, tzinfo=timezone.utc),
        processed_at=datetime(2026, 11, 23, tzinfo=timezone.utc),
        known_categories={"smartphones"},
    )
    assert normalized is None
    assert "invalid_price" in errors
    assert "invalid_stock" in errors
    assert "category_not_in_category_reference" in errors


def test_deduplication_precedence_uses_updated_at_then_ingest_then_hash():
    older = {
        "product_id": 1,
        "title": "old",
        "source_updated_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "source_ingested_at": datetime(2026, 1, 2, tzinfo=timezone.utc),
        "source_record_hash": "a",
    }
    newer = {
        "product_id": 1,
        "title": "new",
        "source_updated_at": datetime(2026, 2, 1, tzinfo=timezone.utc),
        "source_ingested_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "source_record_hash": "b",
    }
    tie_a = {
        "product_id": 1,
        "title": "tie-a",
        "source_updated_at": datetime(2026, 3, 1, tzinfo=timezone.utc),
        "source_ingested_at": datetime(2026, 3, 1, tzinfo=timezone.utc),
        "source_record_hash": "a",
    }
    tie_b = {
        "product_id": 1,
        "title": "tie-b",
        "source_updated_at": datetime(2026, 3, 1, tzinfo=timezone.utc),
        "source_ingested_at": datetime(2026, 3, 1, tzinfo=timezone.utc),
        "source_record_hash": "b",
    }
    unique, removed = deduplicate_products([older, newer, tie_b, tie_a])
    assert len(unique) == 1
    assert unique[0]["title"] == "tie-a"
    assert removed == 3


def test_state_payload_guard_rejects_large_payloads():
    assert_state_payload({"manifest_uri": "s3://bucket/key"})
    with pytest.raises(PayloadTooLargeError):
        assert_state_payload({"value": "x" * 9000})
