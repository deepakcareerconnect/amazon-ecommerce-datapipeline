"""Start the Step Functions pipeline with an explicit, auditable run context.

The script is dry-run by default. Pass ``--execute`` after the deployment has
been approved and after the target state machine ARN has been supplied.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import uuid
from datetime import datetime, timezone

import boto3

RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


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


def _validate_run_id(value: str) -> str:
    if not RUN_ID_PATTERN.match(value):
        raise argparse.ArgumentTypeError(
            "run_id may contain letters, digits, dots, underscores, and hyphens"
        )
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state-machine-arn",
        default=os.getenv("STATE_MACHINE_ARN", ""),
        help="Step Functions state machine ARN (or STATE_MACHINE_ARN).",
    )
    parser.add_argument("--ingestion-date", type=_validate_date, default=_today_utc())
    parser.add_argument(
        "--run-id",
        type=_validate_run_id,
        default=f"exec_{uuid.uuid4().hex[:12]}",
    )
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "ap-south-1"))
    parser.add_argument("--execute", action="store_true", help="Actually start the execution.")
    parser.add_argument("--wait", action="store_true", help="Poll until the execution stops.")
    parser.add_argument("--poll-seconds", type=int, default=10)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    payload = {
        "ingestion_date": args.ingestion_date,
        "run_id": args.run_id,
    }
    # Step Functions execution names must be unique for 90 days. The random
    # suffix keeps intentional reruns of the same raw run possible; the lock is
    # still keyed only by ingestion_date.
    suffix = uuid.uuid4().hex[:8]
    base_name = f"pipeline-{args.ingestion_date}-{args.run_id}".replace(".", "-")
    execution_name = f"{base_name[:71]}-{suffix}"

    if not args.execute:
        print("DRY RUN - no AWS resources were changed.")
        print(
            json.dumps(
                {
                    "state_machine_arn": args.state_machine_arn or "<missing>",
                    "execution_name": execution_name,
                    "input": payload,
                    "region": args.region,
                },
                indent=2,
            )
        )
        return 0

    if not args.state_machine_arn:
        print("ERROR: provide --state-machine-arn or set STATE_MACHINE_ARN", file=sys.stderr)
        return 2

    client = boto3.client("stepfunctions", region_name=args.region)
    response = client.start_execution(
        stateMachineArn=args.state_machine_arn,
        name=execution_name,
        input=json.dumps(payload, separators=(",", ":")),
    )
    execution_arn = response["executionArn"]
    print(json.dumps({"execution_arn": execution_arn, "execution_name": execution_name}, indent=2))

    if not args.wait:
        return 0

    while True:
        described = client.describe_execution(executionArn=execution_arn)
        status = described["status"]
        print(f"status={status}")
        if status != "RUNNING":
            if status != "SUCCEEDED":
                print(json.dumps({"status": status, "stop_date": str(described.get("stopDate"))}))
                return 1
            return 0
        time.sleep(max(args.poll_seconds, 1))


if __name__ == "__main__":
    raise SystemExit(main())
