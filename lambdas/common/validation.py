"""Product validation, normalisation, deterministic deduplication, and quality metrics."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime
from typing import Any, Iterable, Mapping

from common.config import parse_iso_utc

_REQUIRED_TEXT_FIELDS = ("title", "category", "sku")


def canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
        default=str,
    )


def build_source_record_hash(raw: Mapping[str, Any], source_file: str) -> str:
    """Hash the full source record plus its object path.

    Including the source file prevents two source files with identical records
    from collapsing before the documented precedence rules have been applied.
    """

    material = canonical_json(raw) + "\n" + source_file
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            return None
        return int(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return int(text)
        except ValueError:
            return None
    return None


def _as_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _as_text(value: Any, *, strip: bool = True) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        return None
    text = value.strip() if strip else value
    return text if text != "" else None


def _text_list(value: Any) -> tuple[list[str], list[str]]:
    if value is None:
        return [], []
    if not isinstance(value, list):
        return [], ["tags_not_list"]
    tags: list[str] = []
    errors: list[str] = []
    for item in value:
        if isinstance(item, str):
            tags.append(item)
        else:
            errors.append("tag_not_string")
    return tags, errors


def _dimension_value(dimensions: Any, key: str, errors: list[str]) -> float | None:
    if dimensions is None:
        return None
    if not isinstance(dimensions, Mapping):
        errors.append("dimensions_not_object")
        return None
    value = _as_float(dimensions.get(key))
    if value is None:
        return None
    if value < 0:
        errors.append(f"invalid_dimension_{key}")
        return None
    return value


def normalize_product(
    raw: Any,
    *,
    source_file: str,
    source_run_id: str,
    source_system: str,
    source_ingested_at: datetime,
    processed_at: datetime,
    known_categories: set[str] | None = None,
) -> tuple[dict[str, Any] | None, list[str]]:
    """Validate and flatten one raw product.

    Returns `(normalized_record, errors)`. The record is `None` when any
    blocking validation error exists. Bronze layer records are never discarded
    by this function; the caller writes rejected records to quarantine.
    """

    if not isinstance(raw, Mapping):
        return None, ["record_not_object"]

    errors: list[str] = []

    product_id = _as_int(raw.get("id"))
    if product_id is None or product_id <= 0:
        errors.append("invalid_product_id")

    title = _as_text(raw.get("title"))
    category = _as_text(raw.get("category"))
    sku = _as_text(raw.get("sku"))

    if title is None:
        errors.append("missing_title")
    if category is None:
        errors.append("missing_category")
    if sku is None:
        errors.append("missing_sku")

    price = _as_float(raw.get("price"))
    if price is None or price < 0:
        errors.append("invalid_price")
        price = None

    discount = _as_float(raw.get("discountPercentage"))
    if discount is None:
        discount = 0.0
    if discount < 0 or discount > 100:
        errors.append("invalid_discount_percentage")

    rating = _as_float(raw.get("rating"))
    if rating is None:
        rating = 0.0
    if rating < 0 or rating > 5:
        errors.append("invalid_rating")

    stock = _as_int(raw.get("stock"))
    if stock is None or stock < 0:
        errors.append("invalid_stock")

    weight = _as_float(raw.get("weight"))
    if weight is not None and weight < 0:
        errors.append("invalid_weight")
        weight = None

    dimensions = raw.get("dimensions")
    dimension_width = _dimension_value(dimensions, "width", errors)
    dimension_height = _dimension_value(dimensions, "height", errors)
    dimension_depth = _dimension_value(dimensions, "depth", errors)

    tags, tag_errors = _text_list(raw.get("tags"))
    errors.extend(tag_errors)

    minimum_order_quantity = _as_int(raw.get("minimumOrderQuantity"))
    if minimum_order_quantity is not None and minimum_order_quantity < 1:
        errors.append("invalid_minimum_order_quantity")
        minimum_order_quantity = None

    meta = raw.get("meta")
    if meta is None:
        meta = {}
    if not isinstance(meta, Mapping):
        errors.append("meta_not_object")
        meta = {}

    meta_created_at = parse_iso_utc(meta.get("createdAt"))
    meta_updated_at = parse_iso_utc(meta.get("updatedAt"))
    barcode = _as_text(meta.get("barcode"))

    if known_categories and category is not None and category not in known_categories:
        errors.append("category_not_in_category_reference")

    if errors:
        return None, errors

    assert product_id is not None
    assert title is not None
    assert category is not None
    assert sku is not None
    assert price is not None
    assert stock is not None

    final_price = round(price * (1.0 - discount / 100.0), 2)
    source_record_hash = build_source_record_hash(raw, source_file)

    return (
        {
            "product_id": product_id,
            "title": title,
            "description": _as_text(raw.get("description"), strip=False),
            "category": category,
            "brand": _as_text(raw.get("brand")),
            "sku": sku,
            "tags": tags,
            "price": float(price),
            "discount_percentage": float(discount),
            "final_price": float(final_price),
            "rating": float(rating),
            "stock": int(stock),
            "weight": weight,
            "dimension_width": dimension_width,
            "dimension_height": dimension_height,
            "dimension_depth": dimension_depth,
            "warranty_information": _as_text(raw.get("warrantyInformation"), strip=False),
            "shipping_information": _as_text(raw.get("shippingInformation"), strip=False),
            "availability_status": _as_text(raw.get("availabilityStatus")),
            "return_policy": _as_text(raw.get("returnPolicy"), strip=False),
            "minimum_order_quantity": minimum_order_quantity,
            "meta_created_at": meta_created_at,
            "meta_updated_at": meta_updated_at,
            "barcode": barcode,
            "thumbnail": _as_text(raw.get("thumbnail"), strip=False),
            "source_run_id": source_run_id,
            "source_file": source_file,
            "source_system": source_system,
            "source_updated_at": meta_updated_at,
            "source_ingested_at": source_ingested_at,
            "source_record_hash": source_record_hash,
            "processed_at": processed_at,
        },
        [],
    )


def _timestamp_rank(value: Any) -> float:
    parsed = parse_iso_utc(value)
    if parsed is None:
        return float("-inf")
    return parsed.timestamp()


def deduplicate_products(
    records: Iterable[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], int]:
    """Keep the most recent record per product ID.

    Precedence is source meta.updatedAt, then raw S3 ingestion timestamp, then
    a deterministic SHA-256 tie-breaker. run_id is never used as recency.
    """

    materialized = list(records)
    ordered = sorted(
        materialized,
        key=lambda record: (
            -_timestamp_rank(record.get("source_updated_at")),
            -_timestamp_rank(record.get("source_ingested_at")),
            str(record.get("source_record_hash", "")),
        ),
    )

    unique: dict[int, dict[str, Any]] = {}
    for record in ordered:
        product_id = record.get("product_id")
        if product_id is None:
            continue
        unique.setdefault(int(product_id), dict(record))

    duplicates_removed = len(materialized) - len(unique)
    return list(unique.values()), max(duplicates_removed, 0)


def quality_metrics(
    *,
    total_input_records: int,
    valid_records: list[Mapping[str, Any]],
    quarantine_records: list[Mapping[str, Any]],
    duplicates_removed: int,
) -> dict[str, Any]:
    """Build compact, JSON-serialisable silver quality metrics."""

    null_counts: dict[str, int] = {}
    measured_fields = (
        "brand",
        "description",
        "weight",
        "dimension_width",
        "dimension_height",
        "dimension_depth",
        "availability_status",
        "meta_updated_at",
        "barcode",
    )
    for field in measured_fields:
        null_counts[field] = sum(1 for record in valid_records if record.get(field) is None)

    def _values(field: str) -> list[float]:
        values: list[float] = []
        for record in valid_records:
            value = record.get(field)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                values.append(float(value))
        return values

    def _range(field: str) -> dict[str, float | None]:
        values = _values(field)
        if not values:
            return {"min": None, "max": None, "avg": None}
        return {
            "min": min(values),
            "max": max(values),
            "avg": round(sum(values) / len(values), 4),
        }

    categories = sorted({str(record["category"]) for record in valid_records})
    return {
        "total_input_records": total_input_records,
        "valid_records": len(valid_records),
        "quarantine_records": len(quarantine_records),
        "duplicates_removed": duplicates_removed,
        "null_counts": null_counts,
        "ranges": {
            "price": _range("price"),
            "discount_percentage": _range("discount_percentage"),
            "rating": _range("rating"),
            "stock": _range("stock"),
        },
        "distinct_categories": len(categories),
        "categories": categories,
    }
