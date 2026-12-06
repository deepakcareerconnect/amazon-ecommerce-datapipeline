"""Run a reviewed Athena query file with explicit parameters.

Dry-run by default. The SQL files use positional ``?`` parameters. Athena
substitutes execution parameters as SQL text, so string values are supplied as
quoted SQL literals by this helper.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.exceptions import ClientError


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
    parser.add_argument("--database", required=True)
    parser.add_argument("--query-file", required=True, type=Path)
    parser.add_argument("--ingestion-date", type=_validate_date, default=_today_utc())
    parser.add_argument(
        "--param",
        action="append",
        default=[],
        help="Additional positional parameter; passed as a quoted SQL string literal.",
    )
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "ap-south-1"))
    parser.add_argument(
        "--workgroup",
        default=os.getenv("ATHENA_WORKGROUP", "ecommerce-workgroup"),
    )
    parser.add_argument("--output-location", default=os.getenv("ATHENA_OUTPUT_LOCATION", ""))
    parser.add_argument("--execute", action="store_true", help="Actually execute the query.")
    parser.add_argument("--timeout-seconds", type=int, default=600)
    return parser.parse_args(argv)


def _sql_string_literal(value: str) -> str:
    """Return a single-quoted SQL string literal for Athena parameter substitution."""
    return "'" + value.replace("'", "''") + "'"


def _parameters(sql: str, ingestion_date: str, extra: list[str]) -> list[str]:
    if "?" not in sql:
        return []
    return [_sql_string_literal(ingestion_date), *[_sql_string_literal(value) for value in extra]]


def _result_rows(client, query_execution_id: str) -> list[list[str]]:
    rows: list[list[str]] = []
    next_token = None
    while True:
        kwargs = {"QueryExecutionId": query_execution_id}
        if next_token:
            kwargs["NextToken"] = next_token
        response = client.get_query_results(**kwargs)
        rows.extend(
            [column.get("VarCharValue", "") for column in row.get("Data", [])]
            for row in response.get("ResultSet", {}).get("Rows", [])
        )
        next_token = response.get("NextToken")
        if not next_token:
            return rows


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    sql = args.query_file.read_text(encoding="utf-8").strip()
    if not sql:
        print("ERROR: query file is empty", file=sys.stderr)
        return 2
    params = _parameters(sql, args.ingestion_date, args.param)

    if not args.execute:
        print("DRY RUN - no Athena query was executed.")
        print(
            json.dumps(
                {
                    "database": args.database,
                    "workgroup": args.workgroup,
                    "ingestion_date": args.ingestion_date,
                    "parameters": params,
                    "output_location": args.output_location or "<workgroup default>",
                    "sql": sql,
                },
                indent=2,
            )
        )
        return 0

    client = boto3.client("athena", region_name=args.region)
    kwargs = {
        "QueryString": sql,
        "QueryExecutionContext": {"Database": args.database},
        "WorkGroup": args.workgroup,
    }
    if params:
        kwargs["ExecutionParameters"] = params
    if args.output_location:
        kwargs["ResultConfiguration"] = {"OutputLocation": args.output_location}

    try:
        response = client.start_query_execution(**kwargs)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        message = exc.response.get("Error", {}).get("Message", "")
        print(f"ERROR {code}: {message}", file=sys.stderr)
        return 2

    query_execution_id = response["QueryExecutionId"]
    print(f"query_execution_id={query_execution_id}")
    deadline = time.monotonic() + args.timeout_seconds
    while time.monotonic() < deadline:
        described = client.get_query_execution(QueryExecutionId=query_execution_id)
        status = described["QueryExecution"]["Status"]["State"]
        if status in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            break
        time.sleep(2)
    else:
        print("ERROR: Athena query timed out", file=sys.stderr)
        return 1

    execution = described["QueryExecution"]
    status = execution["Status"]["State"]
    print(f"status={status}")
    if status != "SUCCEEDED":
        print(execution["Status"].get("StateChangeReason", ""), file=sys.stderr)
        return 1

    for row in _result_rows(client, query_execution_id):
        print("\t".join(row))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
