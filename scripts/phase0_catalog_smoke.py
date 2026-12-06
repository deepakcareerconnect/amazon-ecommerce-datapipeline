"""Phase 0 smoke test for direct Glue Data Catalog writes and Athena access.

This deliberately bypasses crawlers and bypasses Athena DDL. It creates a
temporary database, external table, and partition with the Glue API, reads them
back, then executes ``SHOW PARTITIONS`` in Athena.

Dry-run by default. Pass ``--execute`` only after AWS write approval.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

PARQUET_INPUT_FORMAT = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
PARQUET_OUTPUT_FORMAT = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
PARQUET_SERDE = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"


def _today_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _validate_date(value: str) -> str:
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d")
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use YYYY-MM-DD") from exc
    if parsed.strftime("%Y-%m-%d") != value:
        raise argparse.ArgumentTypeError("Use a real YYYY-MM-DD date")
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-lake-bucket",
        default=os.getenv("DATA_LAKE_BUCKET", "amazon-ecommerce-data-lake"),
    )
    parser.add_argument("--partition-value", type=_validate_date, default=_today_utc())
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "ap-south-1"))
    parser.add_argument(
        "--athena-workgroup",
        default=os.getenv("ATHENA_WORKGROUP", "primary"),
    )
    parser.add_argument("--athena-output", default=os.getenv("ATHENA_OUTPUT_LOCATION", ""))
    parser.add_argument("--execute", action="store_true", help="Actually create and query resources.")
    parser.add_argument("--keep", action="store_true", help="Keep temporary resources for inspection.")
    parser.add_argument("--timeout-seconds", type=int, default=300)
    return parser.parse_args(argv)


def _table_input(database: str, table: str, location: str) -> dict:
    return {
        "Name": table,
        "Description": "Temporary Phase 0 smoke table.",
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"classification": "parquet", "EXTERNAL": "TRUE"},
        "StorageDescriptor": {
            "Columns": [{"Name": "id", "Type": "bigint"}],
            "Location": location,
            "InputFormat": PARQUET_INPUT_FORMAT,
            "OutputFormat": PARQUET_OUTPUT_FORMAT,
            "Compressed": False,
            "NumberOfBuckets": -1,
            "SerdeInfo": {
                "SerializationLibrary": PARQUET_SERDE,
                "Parameters": {"serialization.format": "1"},
            },
            "SortColumns": [],
            "StoredAsSubDirectories": False,
        },
        "PartitionKeys": [{"Name": "ingestion_date", "Type": "string"}],
    }


def _run_athena(
    client,
    *,
    database: str,
    table: str,
    workgroup: str,
    output: str,
    timeout_seconds: int = 300,
) -> None:
    kwargs = {
        "QueryString": f"SHOW PARTITIONS {database}.{table}",
        "QueryExecutionContext": {"Database": database},
        "WorkGroup": workgroup,
    }
    if output:
        kwargs["ResultConfiguration"] = {"OutputLocation": output}
    response = client.start_query_execution(**kwargs)
    query_execution_id = response["QueryExecutionId"]
    print(f"athena_query_execution_id={query_execution_id}")
    deadline = time.monotonic() + max(timeout_seconds, 1)
    while time.monotonic() < deadline:
        execution = client.get_query_execution(QueryExecutionId=query_execution_id)["QueryExecution"]
        status = execution["Status"]["State"]
        if status in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            break
        time.sleep(2)
    else:
        raise RuntimeError("Athena smoke query timed out")

    if status != "SUCCEEDED":
        reason = execution["Status"].get("StateChangeReason", "")
        raise RuntimeError(f"Athena smoke query {status}: {reason}")
    results = client.get_query_results(QueryExecutionId=query_execution_id)
    rows = [
        [column.get("VarCharValue", "") for column in row.get("Data", [])]
        for row in results.get("ResultSet", {}).get("Rows", [])
    ]
    print("athena_rows=" + json.dumps(rows))


def _cleanup(glue, *, database: str, table: str, partition: str, keep: bool) -> None:
    if keep:
        print("keeping temporary Glue resources")
        return
    for label, fn in (
        ("partition", lambda: glue.delete_partition(
            DatabaseName=database,
            TableName=table,
            PartitionValues=[partition],
        )),
        ("table", lambda: glue.delete_table(DatabaseName=database, Name=table)),
        ("database", lambda: glue.delete_database(Name=database)),
    ):
        try:
            fn()
            print(f"deleted {label}")
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code not in {"EntityNotFoundException", "AccessDeniedException"}:
                print(f"cleanup warning for {label}: {code}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    run_suffix = uuid.uuid4().hex[:8]
    database = f"ecommerce_smoke_{run_suffix}"
    table = "smoke_partitioned"
    prefix = f"_phase0_smoke/{run_suffix}/"
    location = f"s3://{args.data_lake_bucket}/{prefix}"
    output = args.athena_output or f"s3://{args.data_lake_bucket}/athena-smoke/{run_suffix}/"

    if not args.execute:
        print("DRY RUN - no Glue or Athena resources were changed.")
        print(
            json.dumps(
                {
                    "region": args.region,
                    "database": database,
                    "table": table,
                    "location": location,
                    "partition": args.partition_value,
                    "athena_workgroup": args.athena_workgroup,
                    "athena_output": output,
                    "apis": [
                        "glue:CreateDatabase",
                        "glue:CreateTable",
                        "glue:BatchCreatePartition",
                        "glue:GetTable",
                        "glue:GetPartition",
                        "athena:StartQueryExecution",
                        "athena:GetQueryExecution",
                        "athena:GetQueryResults",
                        "glue:DeletePartition",
                        "glue:DeleteTable",
                        "glue:DeleteDatabase",
                    ],
                },
                indent=2,
            )
        )
        return 0

    glue = boto3.client("glue", region_name=args.region)
    athena = boto3.client("athena", region_name=args.region)
    database_created = False
    table_created = False

    try:
        glue.create_database(
            DatabaseInput={
                "Name": database,
                "Description": "Temporary Phase 0 smoke database.",
            }
        )
        database_created = True
        print(f"created database {database}")

        table_input = _table_input(database, table, location)
        glue.create_table(DatabaseName=database, TableInput=table_input)
        table_created = True
        print(f"created table {database}.{table}")

        partition_location = f"{location}ingestion_date={args.partition_value}/"
        partition_input = {
            "Values": [args.partition_value],
            "StorageDescriptor": {
                **table_input["StorageDescriptor"],
                "Location": partition_location,
            },
            "Parameters": {},
        }
        response = glue.batch_create_partition(
            DatabaseName=database,
            TableName=table,
            PartitionInputList=[partition_input],
        )
        if response.get("Errors"):
            raise RuntimeError(f"partition creation errors: {response['Errors']}")
        print(f"created partition ingestion_date={args.partition_value}")

        fetched_table = glue.get_table(DatabaseName=database, Name=table)["Table"]
        assert fetched_table["Name"] == table
        fetched_partition = glue.get_partition(
            DatabaseName=database,
            TableName=table,
            PartitionValues=[args.partition_value],
        )["Partition"]
        assert fetched_partition["Values"] == [args.partition_value]
        print("read back table and partition successfully")

        _run_athena(
            athena,
            database=database,
            table=table,
            workgroup=args.athena_workgroup,
            output=output,
            timeout_seconds=args.timeout_seconds,
        )
        print("PHASE 0 SMOKE TEST PASSED")
        return 0
    except ClientError as exc:
        error = exc.response.get("Error", {})
        print(
            f"PHASE 0 SMOKE TEST FAILED: {error.get('Code', '')}: {error.get('Message', '')}",
            file=sys.stderr,
        )
        return 2
    except Exception as exc:
        print(f"PHASE 0 SMOKE TEST FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        if database_created or table_created:
            _cleanup(
                glue,
                database=database,
                table=table,
                partition=args.partition_value,
                keep=args.keep,
            )


if __name__ == "__main__":
    raise SystemExit(main())
