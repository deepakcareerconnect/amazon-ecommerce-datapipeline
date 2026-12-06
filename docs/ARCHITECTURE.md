# Architecture

## 1. Purpose and Scope

The pipeline turns the existing DummyJSON raw landing data into analytics-ready Parquet in an S3
medallion layout:

```text
raw JSON  ->  bronze Parquet  ->  silver Parquet  ->  gold Parquet  ->  Glue Catalog / Athena
```

It is designed as a production-style portfolio implementation that demonstrates:

- batch orchestration and concurrency control;
- immutable raw data and deterministic derived layers;
- validation, quarantine, and data-quality metrics;
- idempotent reruns and failure recovery;
- direct Glue Data Catalog registration without crawlers or Glue ETL Jobs;
- least-privilege runtime permissions;
- operational visibility through structured logs, EMF metrics, alarms, and a dashboard.

The existing ingestion application in `ingestion/` is preserved. It continues to write raw JSON under
`raw/products/...` and `raw/categories/...`. The pipeline only reads that data.

## 2. High-Level Architecture

```text
                    +---------------------------+
                    | Existing ingestion job    |
                    | DummyJSON API -> raw JSON |
                    +-------------+-------------+
                                  |
                                  v
                 s3://amazon-ecommerce-raw/raw/...
                                  |
                                  |  start execution
                                  v
                    +---------------------------+
                    | Step Functions            |
                    | STANDARD state machine    |
                    +-------------+-------------+
                                  |
              +-------------------+-------------------+
              |                                       |
              v                                       v
   +----------------------+                 +----------------------+
   | DynamoDB lock        |                 | Lambda tasks         |
   | snapshot#<date>      |                 | 1. raw_to_bronze     |
   | conditional writes   |                 | 2. bronze_to_silver  |
   | TTL + owner token    |                 | 3. silver_to_gold    |
   +----------------------+                 | 4. register_catalog  |
                                            +----------+-----------+
                                                       |
                                                       v
                               s3://amazon-ecommerce-data-lake/
                               bronze/ -> silver/ -> gold/
                                                       |
                                                       v
                                            Glue Data Catalog
                                                       |
                                                       v
                                                    Athena
```

The Step Functions payload contains only identifiers and compact summaries. Detailed manifests and data
remain in S3; each task's result is checked against an 8 KiB payload guard.

## 3. Components

| Component | Responsibility |
|---|---|
| Existing ingestion | Fetches DummyJSON data and writes immutable raw JSON. |
| `lock_manager` Lambda | Acquires, renews, releases, and describes a DynamoDB snapshot lock. |
| `raw_to_bronze` Lambda | Discovers the selected raw run, converts JSON pages to bronze Parquet, quarantines malformed JSON, writes a per-run manifest. |
| `bronze_to_silver` Lambda | Reads successful bronze manifests, validates records, normalizes fields, deduplicates by product ID, writes the daily canonical silver snapshot and quality metrics. |
| `silver_to_gold` Lambda | Builds dimensions, an inventory fact, and analytics tables from the canonical silver snapshot. |
| `register_catalog` Lambda | Idempotently creates Glue databases/tables and registers date/category partitions. |
| Step Functions | Orders tasks, applies retries, and releases the lock on both success and failure. |
| DynamoDB | Prevents two executions from processing the same snapshot concurrently. |
| S3 | Durable data lake, manifests, success markers, quarantine, and reports. |
| Glue Data Catalog | Table metadata and partitions used by Athena. |
| Athena | Ad-hoc analytical SQL over gold (and bronze/silver for quality analysis). |
| CloudWatch | Structured logs, EMF metrics, alarms, and a dashboard. |

## 4. S3 Layout and Commit Protocol

### 4.1 Raw (existing, immutable)

```text
s3://amazon-ecommerce-raw/
  raw/products/ingestion_date=YYYY-MM-DD/run_id=<run>/category=<category>/page_<n>.json
  raw/categories/ingestion_date=YYYY-MM-DD/run_id=<run>/categories_<timestamp>.json
  logs/ingestion/.../metadata.json
```

The pipeline never writes, moves, or deletes raw objects.

### 4.2 Bronze

```text
s3://amazon-ecommerce-data-lake/
  bronze/products/ingestion_date=YYYY-MM-DD/category=<category>/part-<sha256-prefix>.parquet
  bronze/categories/ingestion_date=YYYY-MM-DD/part-<sha256-prefix>.parquet
  bronze/_quarantine/ingestion_date=YYYY-MM-DD/run_id=<run>.parquet
  bronze/_manifests/ingestion_date=YYYY-MM-DD/run_id=<run>.json
  bronze/_manifests/ingestion_date=YYYY-MM-DD/failures/run_id=<run>.json
  bronze/_SUCCESS/ingestion_date=YYYY-MM-DD/run_id=<run>.json
```

- Product and category Parquet keys are deterministic from the source object key, so rerunning the
  same raw run rewrites the same paths.
- The success manifest is written after all data objects. The success marker points at the manifest.
- Failure manifests are written under `failures/` so a failed retry cannot destroy the last successful
  manifest for the same run ID.

### 4.3 Silver

```text
s3://amazon-ecommerce-data-lake/
  silver/products/ingestion_date=YYYY-MM-DD/part-00000.parquet
  silver/categories/ingestion_date=YYYY-MM-DD/part-00000.parquet
  silver/quarantine/products/ingestion_date=YYYY-MM-DD/part-00000.parquet
  silver/_quality/ingestion_date=YYYY-MM-DD/metrics.json
  silver/_manifests/ingestion_date=YYYY-MM-DD/snapshot.json
  silver/_manifests/ingestion_date=YYYY-MM-DD/failures/run_id=<run>.json
  silver/_SUCCESS/ingestion_date=YYYY-MM-DD.json
```

Silver is a **canonical daily snapshot**, not an append-only history. The snapshot manifest points to the
current products and categories files for that date. A failed run writes a separate failure manifest and
never overwrites the last successful canonical manifest.

### 4.4 Gold

```text
s3://amazon-ecommerce-data-lake/
  gold/dimensions/dim_product/ingestion_date=YYYY-MM-DD/part-00000.parquet
  gold/dimensions/dim_category/ingestion_date=YYYY-MM-DD/part-00000.parquet
  gold/facts/fact_inventory/ingestion_date=YYYY-MM-DD/part-00000.parquet
  gold/analytics/category_metrics/ingestion_date=YYYY-MM-DD/part-00000.parquet
  gold/analytics/top_expensive_products/ingestion_date=YYYY-MM-DD/part-00000.parquet
  gold/analytics/low_stock_products/ingestion_date=YYYY-MM-DD/part-00000.parquet
  gold/analytics/rating_analysis/ingestion_date=YYYY-MM-DD/part-00000.parquet
  gold/analytics/inventory_summary/ingestion_date=YYYY-MM-DD/part-00000.parquet
  gold/reports/pipeline_run_summary/ingestion_date=YYYY-MM-DD/run_id=<run>.json
  gold/reports/catalog_registration/ingestion_date=YYYY-MM-DD/run_id=<run>.json
  gold/_manifests/ingestion_date=YYYY-MM-DD/snapshot.json
  gold/_manifests/ingestion_date=YYYY-MM-DD/failures/run_id=<run>.json
  gold/_SUCCESS/ingestion_date=YYYY-MM-DD.json
```

Gold tables use one Parquet file per table per daily snapshot. This keeps v1 simple and makes reruns
deterministic.

### 4.5 Manifest Contract

Each manifest contains:

- `manifest_version`, `layer`, `status`, `ingestion_date`, `run_id`;
- `pipeline_execution_id`, `schema_version`, `dedup_precedence_version`;
- `started_at`, `finished_at`;
- `counts`;
- `inputs` and `outputs` with S3 URIs, ETags, sizes, and row counts;
- `quarantine`, `quality`, and `errors`;
- optional `extra` metadata.

Detailed data and full manifests stay in S3. Step Functions carries only identifiers and compact
summaries; tasks replace the prior task result with the next task's small input payload.

## 5. Ordering and Idempotency

### 5.1 Deterministic Keys

- Bronze product keys hash the raw source key; category keys hash the category source key.
- Silver and gold snapshot keys are canonical per `ingestion_date`.
- Run-specific reports and failure manifests include `run_id`.
- Keys never include timestamps that change on retry.

### 5.2 Write-Then-Commit

For every layer:

1. Write data objects.
2. Write the manifest.
3. Write the success marker.

A reader can therefore use the manifest/success marker as the commit boundary. For bronze, downstream
processing reads successful per-run manifests and verifies their success markers. For silver and gold,
downstream processing reads the canonical snapshot manifest for the date.

### 5.3 Reruns

Rerunning the same raw run overwrites the same bronze paths, then rewrites the manifest. Rerunning silver
or gold overwrites the canonical snapshot tables and manifest. A failed rerun writes only a failure
manifest under `failures/`; the previous canonical success manifest is retained.

S3 is not transactional across objects. If a process dies after writing some data objects but before
writing the manifest, a rerun repairs the canonical files. This limitation is documented and acceptable
for v1.

## 6. Concurrency Lock

The lock key is:

```text
snapshot#<ingestion_date>
```

The owner token is:

```text
<ingestion_date>:<run_id>:<step-functions-execution-name>
```

The DynamoDB table uses a conditional `PutItem`:

```text
attribute_not_exists(lock_key)
OR expires_at_epoch < :now
OR owner_token = :owner
```

Properties:

- Same owner may retry acquire.
- Another owner is rejected while the lease is live.
- An expired lock can be recovered immediately even before DynamoDB TTL cleanup.
- TTL is enabled on `expires_at_epoch` (epoch seconds).
- Release is conditional on owner token, so a stale execution cannot release a new owner's lock.
- The Step Functions failure path always attempts release with `ignore_missing=true`.
- The state machine's acquire task uses `raise_on_conflict=false`; a `Choice` state routes `LOCK_HELD`
  to a terminal `SnapshotLocked` failure without attempting a release.

## 7. Validation and Deduplication

### 7.1 Structural Validation (Bronze)

`raw_to_bronze` records malformed JSON, non-list product payloads, and non-object records in
`bronze/_quarantine/...`. It does not discard raw data. Product records with invalid IDs are still
written to bronze, because bronze is raw-aligned; business validation happens in silver.

### 7.2 Business Validation (Silver)

A product is rejected when required fields are missing or invalid, for example:

- missing/zero/negative product ID;
- missing title, category, or SKU;
- missing/negative price or stock;
- discount outside 0–100 (missing discount defaults to 0);
- rating outside 0–5 (missing rating defaults to 0);
- negative weight or dimensions;
- invalid tags, dimensions, or meta object;
- category not present in the raw category reference;
- malformed embedded raw payload.

Rejected records go to `silver/quarantine/products/` with one or more `error_reasons`. Valid records are
normalized into the silver schema.

### 7.3 Deterministic Deduplication

The precedence order is:

1. `source_updated_at` descending (source `meta.updatedAt`);
2. `source_ingested_at` descending (raw S3 object `LastModified`);
3. `source_record_hash` ascending (SHA-256 of canonical JSON + source URI).

`run_id` is never used as a recency proxy. Ties are resolved deterministically by the hash.

## 8. Gold Model

- `dim_product`: descriptive product attributes only (no price, stock, rating, or inventory measures).
- `dim_category`: category key/name.
- `fact_inventory`: one row per product per snapshot:
  - price, discounted price, stock, inventory value, rating;
  - low-stock flag;
  - availability status and source run ID.
- `category_metrics`: category-level price/stock/inventory aggregates.
- `top_expensive_products`: top N by price per category with deterministic tie-break by product ID.
- `low_stock_products`: products where `stock <= LOW_STOCK_THRESHOLD` (includes out-of-stock).
- `rating_analysis`: product counts by category and rating bucket.
- `inventory_summary`: one-row daily catalogue/inventory summary.

`inventory_value = price * stock`. `discounted_price = price * (1 - discount_percentage / 100)`, rounded
to two decimals.

## 9. Glue Data Catalog Registration

The `register_catalog` Lambda:

1. Reads the successful bronze manifest for the requested run/date.
2. Creates the `ecommerce_bronze`, `ecommerce_silver`, and `ecommerce_gold` databases if missing.
3. Creates 14 external Parquet tables if missing.
4. Registers partitions for the current `ingestion_date`; bronze products also receive one partition per
   category.
5. Writes a catalog registration report to S3.

There are **no Glue Crawlers** and **no Glue ETL Jobs**. If catalog writes are denied, the pipeline fails
and Phase 0 must be used to diagnose the missing permission; Athena DDL is not used as a permission
bypass.

Schema updates are opt-in through `UPDATE_CATALOG_SCHEMA=true`; the default is to preserve existing table
definitions.

## 10. Observability

- Lambda logs are single-line JSON with timestamps, level, logger, message, and structured fields.
- EMF metrics are emitted under the `EcommercePipeline` namespace.
- CloudWatch alarms cover Lambda errors for all five functions and Step Functions execution failures.
- A dashboard displays Lambda errors and Step Functions execution counts.
- Optional SNS email alerts are enabled by setting `AlertEmail`.
- Execution history includes Step Functions execution data because `IncludeExecutionData: true`; review
  this in production for payload sensitivity.

## 11. Security

- Runtime roles are scoped to the exact bucket prefixes and APIs they need.
- Raw data is read-only to the pipeline.
- No credentials or secrets are written to S3, logs, manifests, or Step Functions payloads.
- Buckets remain SSE-S3 encrypted with public access blocked (existing configuration).
- DynamoDB and CloudWatch resources are created by the stack.
- Deployment requires `CAPABILITY_NAMED_IAM`; review the generated changeset before deploying.

## 12. Scaling Path

The v1 design is intentionally simple and suitable for the current data size. Future scaling options:

| Bottleneck | Future design |
|---|---|
| Many raw pages | Step Functions Distributed Map or SQS fan-out. |
| Large Parquet files | PyArrow streaming or chunked writes; Glue/EMR/Spark only if justified. |
| Many categories/partitions | Partition projection or batched catalog registration. |
| Long analytical scans | Athena partition filters, compaction, and S3 lifecycle. |
| Multiple concurrent dates | Lock per snapshot already permits different dates to run concurrently. |
| High-volume ingestion | EventBridge/S3 event trigger with idempotency keys. |

## 13. Explicit Non-Goals

- No Glue ETL Jobs.
- No Glue Crawlers.
- No CDC/streaming pipeline.
- No Redshift, EMR, or Spark runtime.
- No automatic deployment or AWS writes by tests.
- No changes to existing raw data or ingestion behavior.
