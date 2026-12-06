"""Generate the troubleshooting Athena DDL from the same catalog specs used by Lambda.

The deployed path is the ``register_catalog`` Lambda calling the Glue Data
Catalog API. This DDL exists for controlled manual recovery and review only.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LAMBDA_ROOT = ROOT / "lambdas"
for candidate in (str(LAMBDA_ROOT), str(ROOT)):
    if candidate not in sys.path:
        sys.path.insert(0, candidate)

from common.catalog_specs import DATABASES, TABLE_SPECS, table_location  # noqa: E402


def render(bucket: str) -> str:
    lines = [
        "-- Generated from lambdas/common/catalog_specs.py.",
        "-- Primary path: register_catalog Lambda -> Glue Data Catalog APIs.",
        "-- Do not use MSCK REPAIR: partitions are registered explicitly by the pipeline.",
        "",
    ]
    for database, description in DATABASES:
        lines.append(f"CREATE DATABASE IF NOT EXISTS {database} COMMENT '{description}';")
    lines.append("")
    for spec in TABLE_SPECS:
        lines.append(f"CREATE EXTERNAL TABLE IF NOT EXISTS {spec.database}.{spec.name} (")
        column_lines = [f"  {column.name} {column.type}" for column in spec.columns]
        lines.append(",\n".join(column_lines))
        lines.append(")")
        lines.append(
            "PARTITIONED BY ("
            + ", ".join(f"{name} string" for name in spec.partition_keys)
            + ")"
        )
        lines.append("STORED AS PARQUET")
        lines.append(f"LOCATION '{table_location(bucket, spec)}'")
        lines.append(
            "TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');"
        )
        lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bucket",
        default=os.getenv("DATA_LAKE_BUCKET", "amazon-ecommerce-data-lake"),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT / "infrastructure" / "athena" / "ddl" / "all_tables.sql",
    )
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(render(args.bucket), encoding="utf-8")
    print(f"Wrote {args.output} for bucket {args.bucket}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
