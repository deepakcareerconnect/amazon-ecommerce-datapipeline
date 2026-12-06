"""Small, typed S3 helpers used by the pipeline Lambdas."""

from __future__ import annotations

import json
import os
from typing import Any, Iterable, Iterator

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

_BOTO_CONFIG = Config(retries={"max_attempts": 5, "mode": "standard"})


class ObjectNotFoundError(FileNotFoundError):
    """Raised when an expected S3 object does not exist."""


def get_s3_client(region_name: str | None = None):
    """Create an S3 client using the Lambda execution role or local profile."""

    return boto3.client(
        "s3",
        region_name=region_name or os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION"),
        config=_BOTO_CONFIG,
    )


def build_uri(bucket: str, key: str) -> str:
    return f"s3://{bucket}/{key.lstrip('/')}"


def parse_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith("s3://"):
        raise ValueError(f"Not an S3 URI: {uri}")
    without_scheme = uri[5:]
    bucket, separator, key = without_scheme.partition("/")
    if not bucket or not separator or not key:
        raise ValueError(f"Invalid S3 URI: {uri}")
    return bucket, key


def iter_objects(
    s3_client,
    bucket: str,
    prefix: str,
    suffix: str | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield object metadata from a paginated S3 listing."""

    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []) or []:
            key = obj.get("Key", "")
            if suffix and not key.endswith(suffix):
                continue
            yield obj


def list_objects(
    s3_client,
    bucket: str,
    prefix: str,
    suffix: str | None = None,
) -> list[dict[str, Any]]:
    return list(iter_objects(s3_client, bucket, prefix, suffix=suffix))


def list_common_prefixes(s3_client, bucket: str, prefix: str) -> list[str]:
    paginator = s3_client.get_paginator("list_objects_v2")
    prefixes: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for item in page.get("CommonPrefixes", []) or []:
            value = item.get("Prefix")
            if value:
                prefixes.append(value)
    return prefixes


def get_bytes(s3_client, bucket: str, key: str) -> bytes:
    try:
        response = s3_client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if _is_not_found(exc):
            raise ObjectNotFoundError(f"s3://{bucket}/{key}") from exc
        raise
    return response["Body"].read()


def get_json(s3_client, bucket: str, key: str) -> Any:
    return json.loads(get_bytes(s3_client, bucket, key).decode("utf-8"))


def put_bytes(
    s3_client,
    bucket: str,
    key: str,
    body: bytes,
    content_type: str = "application/octet-stream",
    metadata: dict[str, str] | None = None,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "Bucket": bucket,
        "Key": key,
        "Body": body,
        "ContentType": content_type,
    }
    if metadata:
        kwargs["Metadata"] = {str(k): str(v) for k, v in metadata.items()}

    response = s3_client.put_object(**kwargs)
    return {
        "uri": build_uri(bucket, key),
        "etag": str(response.get("ETag", "")).strip('"'),
        "version_id": response.get("VersionId"),
        "size": len(body),
    }


def put_json(s3_client, bucket: str, key: str, value: Any) -> dict[str, Any]:
    body = json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return put_bytes(s3_client, bucket, key, body, content_type="application/json")


def head_object(s3_client, bucket: str, key: str) -> dict[str, Any] | None:
    try:
        return s3_client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if _is_not_found(exc):
            return None
        raise


def object_exists(s3_client, bucket: str, key: str) -> bool:
    return head_object(s3_client, bucket, key) is not None


def _is_not_found(exc: ClientError) -> bool:
    code = str(exc.response.get("Error", {}).get("Code", ""))
    return code in {"404", "NoSuchKey", "NotFound"}


def clean_etag(value: Any) -> str:
    return str(value or "").strip('"')


def object_summary(obj: dict[str, Any]) -> dict[str, Any]:
    return {
        "key": obj.get("Key"),
        "size": obj.get("Size"),
        "etag": clean_etag(obj.get("ETag")),
        "last_modified": obj.get("LastModified"),
    }


def read_all_json_objects(
    s3_client,
    bucket: str,
    keys: Iterable[str],
) -> list[Any]:
    return [get_json(s3_client, bucket, key) for key in keys]
