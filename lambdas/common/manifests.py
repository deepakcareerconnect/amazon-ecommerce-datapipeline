"""Layer manifests, success markers, and Step Functions payload guards."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Mapping

from common.config import iso_utc, utc_now
from common.errors import ManifestError, PayloadTooLargeError
from common.s3_utils import build_uri, get_json, list_objects, put_json

MANIFEST_VERSION = "1.0"
SUCCESS_STATUS = "SUCCESS"
FAILED_STATUS = "FAILED"


def sha256_bytes(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def build_manifest(
    *,
    layer: str,
    ingestion_date: str,
    run_id: str,
    status: str,
    started_at: str | None = None,
    pipeline_execution_id: str | None = None,
    schema_version: str = "1.0",
    dedup_precedence_version: str | None = None,
    counts: Mapping[str, Any] | None = None,
    inputs: list[Mapping[str, Any]] | None = None,
    outputs: list[Mapping[str, Any]] | None = None,
    quarantine: list[Mapping[str, Any]] | None = None,
    quality: Mapping[str, Any] | None = None,
    errors: list[Mapping[str, Any]] | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    manifest: dict[str, Any] = {
        "manifest_version": MANIFEST_VERSION,
        "layer": layer,
        "status": status,
        "ingestion_date": ingestion_date,
        "run_id": run_id,
        "pipeline_execution_id": pipeline_execution_id,
        "schema_version": schema_version,
        "dedup_precedence_version": dedup_precedence_version,
        "started_at": started_at or iso_utc(),
        "finished_at": iso_utc(),
        "counts": dict(counts or {}),
        "inputs": [dict(item) for item in (inputs or [])],
        "outputs": [dict(item) for item in (outputs or [])],
        "quarantine": [dict(item) for item in (quarantine or [])],
        "quality": dict(quality or {}),
        "errors": [dict(item) for item in (errors or [])],
    }
    if extra:
        manifest["extra"] = dict(extra)
    return manifest


def write_manifest(
    s3_client,
    bucket: str,
    key: str,
    manifest: Mapping[str, Any],
) -> dict[str, Any]:
    written = put_json(s3_client, bucket, key, manifest)
    written["manifest_uri"] = build_uri(bucket, key)
    return written


def read_manifest(s3_client, bucket: str, key: str) -> dict[str, Any]:
    value = get_json(s3_client, bucket, key)
    if not isinstance(value, dict):
        raise ManifestError(f"Manifest at s3://{bucket}/{key} is not a JSON object")
    if value.get("status") not in {SUCCESS_STATUS, FAILED_STATUS}:
        raise ManifestError(f"Manifest at s3://{bucket}/{key} has invalid status")
    return value


def list_successful_manifests(
    s3_client,
    bucket: str,
    prefix: str,
) -> list[dict[str, Any]]:
    manifests: list[dict[str, Any]] = []
    for obj in list_objects(s3_client, bucket, prefix, suffix=".json"):
        key = obj["Key"]
        if "/_SUCCESS/" in key:
            continue
        try:
            manifest = read_manifest(s3_client, bucket, key)
        except Exception:
            continue
        if manifest.get("status") == SUCCESS_STATUS:
            manifest["_manifest_key"] = key
            manifest["_manifest_uri"] = build_uri(bucket, key)
            manifests.append(manifest)
    manifests.sort(key=lambda item: str(item.get("finished_at", "")))
    return manifests


def write_success_marker(
    s3_client,
    bucket: str,
    key: str,
    manifest_uri: str,
    manifest_checksum: str | None = None,
) -> dict[str, Any]:
    payload = {
        "status": SUCCESS_STATUS,
        "manifest_uri": manifest_uri,
        "manifest_checksum": manifest_checksum,
        "committed_at": iso_utc(utc_now()),
    }
    return put_json(s3_client, bucket, key, payload)


def payload_size_bytes(payload: Mapping[str, Any]) -> int:
    return len(json.dumps(payload, separators=(",", ":"), default=str).encode("utf-8"))


def assert_state_payload(payload: Mapping[str, Any], limit: int = 8192) -> None:
    size = payload_size_bytes(payload)
    if size > limit:
        raise PayloadTooLargeError(
            f"Lambda state payload is {size} bytes; limit is {limit} bytes. "
            "Store detailed data in S3 and return only a manifest URI."
        )
