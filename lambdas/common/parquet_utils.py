"""PyArrow Parquet read/write helpers for S3."""

from __future__ import annotations

import io
from typing import Any, Iterable, Mapping

import pyarrow as pa
import pyarrow.parquet as pq

from common.s3_utils import put_bytes, get_bytes


def table_from_rows(
    rows: Iterable[Mapping[str, Any]],
    schema: pa.Schema,
) -> pa.Table:
    materialized = list(rows)
    return pa.Table.from_pylist(materialized, schema=schema)


def write_table_to_s3(
    s3_client,
    bucket: str,
    key: str,
    table: pa.Table,
    compression: str = "snappy",
) -> dict[str, Any]:
    """Write a PyArrow table to S3 as Parquet and return commit metadata."""

    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression=compression)
    body = buffer.getvalue()
    written = put_bytes(
        s3_client,
        bucket,
        key,
        body,
        content_type="application/vnd.apache.parquet",
        metadata={"compression": compression, "rows": str(table.num_rows)},
    )
    written["rows"] = table.num_rows
    return written


def write_rows_to_s3(
    s3_client,
    bucket: str,
    key: str,
    rows: Iterable[Mapping[str, Any]],
    schema: pa.Schema,
    compression: str = "snappy",
) -> dict[str, Any]:
    table = table_from_rows(rows, schema)
    return write_table_to_s3(
        s3_client,
        bucket,
        key,
        table,
        compression=compression,
    )


def read_table_from_s3(
    s3_client,
    bucket: str,
    key: str,
    columns: list[str] | None = None,
) -> pa.Table:
    body = get_bytes(s3_client, bucket, key)
    return pq.read_table(io.BytesIO(body), columns=columns)


def table_to_rows(table: pa.Table) -> list[dict[str, Any]]:
    return table.to_pylist()


def schema_column_names(schema: pa.Schema) -> list[str]:
    return [field.name for field in schema]


def empty_table(schema: pa.Schema) -> pa.Table:
    return pa.Table.from_pylist([], schema=schema)
