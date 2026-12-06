# Athena DDL and Queries

This directory contains reviewed SQL for troubleshooting and analysis. It is **not** the primary
deployment path.

- The deployed pipeline creates Glue databases, tables, and partitions through the `register_catalog`
  Lambda using the Glue Data Catalog API.
- `ddl/all_tables.sql` is generated from the same `TableSpec` definitions used by that Lambda.
- Do **not** use Athena DDL as a workaround for denied Glue Catalog writes. Fix the runtime permission or
  the caller policy instead.
- Do **not** run `MSCK REPAIR TABLE`. Partitions are registered explicitly by the pipeline.

## Files

```text
infrastructure/athena/
├── ddl/
│   └── all_tables.sql        Generated reference DDL (manual recovery/review only)
└── queries/
    ├── 01_bronze_product_counts.sql
    ├── 02_silver_quality_summary.sql
    ├── 03_gold_inventory_by_category.sql
    ├── 04_top_expensive_products.sql
    ├── 05_low_stock_products.sql
    ├── 06_inventory_summary.sql
    ├── 07_rating_analysis.sql
    └── 08_silver_quarantine_reasons.sql
```

## Regenerating the DDL

The DDL is generated from `lambdas/common/catalog_specs.py`:

```powershell
.\.venv\Scripts\python.exe scripts\generate_athena_ddl.py
```

To target a different data-lake bucket:

```powershell
.\.venv\Scripts\python.exe scripts\generate_athena_ddl.py `
  --bucket amazon-ecommerce-data-lake `
  --output infrastructure\athena\ddl\all_tables.sql
```

The checked-in DDL uses `s3://amazon-ecommerce-data-lake/` by default. If the bucket changes, regenerate
the file and update this note.

## Query Conventions

- Every query uses a positional `?` parameter for `ingestion_date`.
- Always filter by `ingestion_date`; this is the partition key and controls Athena scan cost.
- Bronze product queries should also filter by `category` where possible.
- The queries use only the three project databases: `ecommerce_bronze`, `ecommerce_silver`, and
  `ecommerce_gold`.
- The SQL is stored as files so it can be reviewed before execution.

## Running a Query

The runner is a dry run by default:

```powershell
.\.venv\Scripts\python.exe scripts\run_athena_queries.py `
  --database ecommerce_gold `
  --query-file infrastructure\athena\queries\06_inventory_summary.sql `
  --ingestion-date 2026-11-23 `
  --workgroup ecommerce-workgroup `
  --output-location s3://amazon-ecommerce-data-lake/athena-results/
```

After deployment and approval, add `--execute`:

```powershell
.\.venv\Scripts\python.exe scripts\run_athena_queries.py `
  --database ecommerce_gold `
  --query-file infrastructure\athena\queries\06_inventory_summary.sql `
  --ingestion-date 2026-11-23 `
  --workgroup ecommerce-workgroup `
  --output-location s3://amazon-ecommerce-data-lake/athena-results/ `
  --execute
```

For a database containing a query that needs extra positional parameters, repeat `--param`:

```powershell
--param value1 --param value2
```

The runner binds parameters through Athena `ExecutionParameters`; it does not interpolate values into the
SQL string.

If `--output-location` is omitted, the workgroup default is used. If the workgroup has no default result
location, provide the output location explicitly.

## Query Inventory

| Query | Database | Purpose | Expected v1 result |
|---|---|---|---|
| `01_bronze_product_counts.sql` | `ecommerce_bronze` | Product rows by category | 5 categories; 58 rows total |
| `02_silver_quality_summary.sql` | `ecommerce_silver` | Valid products, categories, null brands, source runs | 58 / 5 / 0 / 1 |
| `03_gold_inventory_by_category.sql` | `ecommerce_gold` | Inventory and pricing by category | 5 rows |
| `04_top_expensive_products.sql` | `ecommerce_gold` | Top-priced products per category | Up to 15 rows |
| `05_low_stock_products.sql` | `ecommerce_gold` | Low-stock/out-of-stock products | 12 rows |
| `06_inventory_summary.sql` | `ecommerce_gold` | One-row daily summary | 1 row |
| `07_rating_analysis.sql` | `ecommerce_gold` | Rating distribution by category | 5 categories × buckets |
| `08_silver_quarantine_reasons.sql` | `ecommerce_silver` | Quarantine reason counts | 0 rows for the clean raw run |

The query results depend on the currently registered partitions. If a partition is missing, run the
pipeline's `register_catalog` step or investigate the catalog registration report; do not run `MSCK
REPAIR`.

## Manual Recovery

Only use the DDL as a controlled recovery aid:

1. Confirm the Glue table is missing or incorrect.
2. Confirm the S3 data exists and the canonical manifest is successful.
3. Review `ddl/all_tables.sql` against the current `catalog_specs.py`.
4. Apply only the specific statement needed, in a non-production or approved environment.
5. Register partitions explicitly with the Glue API or a reviewed `ALTER TABLE ... ADD PARTITION`
   statement.
6. Re-run the `register_catalog` Lambda to restore the normal path.

The DDL does not create the data. It only defines external tables over existing S3 prefixes.

## Cost Notes

- Keep the `ingestion_date` filter in every query.
- Avoid `SELECT *` on bronze or silver tables for routine checks.
- The optional Athena workgroup enforces a 1 GiB per-query scan cutoff.
- Athena results written to `athena-results/` should have an S3 lifecycle expiry (for example 7–30 days).
- See `docs/COST_ESTIMATION.md` for indicative costs.
