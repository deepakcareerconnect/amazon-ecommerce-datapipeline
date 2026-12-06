# Implementation Plan

The project is implemented in phases so AWS permissions, catalog behavior, and cost-sensitive resources
are verified before the full stack is deployed.

## Status Summary

| Phase | Scope | Status |
|---|---|---|
| 0 | Discovery and Glue/Athena smoke test | Complete; smoke test passed on 2026-12-06 |
| 1 | Foundation: schemas, config, keys, manifests, Parquet helpers | Complete locally, tested |
| 2 | Raw -> bronze | Complete locally, tested |
| 3 | Bronze -> silver | Complete locally, tested |
| 4 | Silver -> gold | Complete locally, tested |
| 5 | Glue Catalog registration | Complete; verified against the real Glue Catalog |
| 6 | Step Functions, DynamoDB lock, IAM, observability | Deployed; end-to-end execution succeeded |
| 7 | Test hardening, documentation, cost estimation | Complete; AWS acceptance and idempotency rerun passed |

The `ecommerce-datapipeline-dev` stack was deployed in `ap-south-1` on 2026-12-06. The acceptance snapshot
(`ingestion_date=2026-11-23`, `run_id=exec_621943e1c5dc`) completed successfully, and an idempotent rerun
produced identical counts. Future deployments and destructive cleanup still require explicit approval.

## Phase 0: Discovery and Catalog Smoke Test

### Goals

- Confirm existing buckets, raw layout, and sample data.
- Confirm whether the caller can write directly to the Glue Data Catalog.
- Confirm Athena can read a Glue table/partition without using Athena DDL.

### Work

- [x] Read-only AWS discovery: `ap-south-1`, bucket names, encryption, public-access settings.
- [x] Validate the existing raw run layout and data profile.
- [x] Confirm no existing pipeline Lambda/Step Functions resources.
- [x] Implement `scripts/phase0_catalog_smoke.py`.
- [x] Run the script with `--execute` after explicit approval.
- [x] Record the observed Glue/Athena permissions and cost impact.

Observed result: the temporary database/table/partition and Athena `SHOW PARTITIONS` query succeeded,
then all temporary Glue resources and the Athena smoke-result prefix were removed. Athena query bytes were
negligible for the empty smoke partition.

### Smoke Test Behavior

The script creates a temporary database, external table, and partition using the Glue API, reads them
back, executes `SHOW PARTITIONS` in Athena, then removes the temporary resources unless `--keep` is set.
It does not use a crawler or Athena DDL.

### Exit Criteria

- `CreateDatabase`, `CreateTable`, `BatchCreatePartition`, `GetTable`, and `GetPartition` succeed.
- Athena `StartQueryExecution`, `GetQueryExecution`, and `GetQueryResults` succeed.
- Cleanup succeeds.
- Missing permissions are documented before Phase 6 deployment.

## Phase 1: Foundation

### Deliverables

- `lambdas/common/config.py`: environment config, run context, UTC helpers.
- `lambdas/common/errors.py`: typed exceptions.
- `lambdas/common/keys.py`: deterministic S3 keys and raw-key parsing.
- `lambdas/common/schemas.py`: PyArrow schemas for every dataset.
- `lambdas/common/catalog_specs.py`: Glue table definitions derived from the same field list.
- `lambdas/common/parquet_utils.py`: PyArrow S3 read/write.
- `lambdas/common/s3_utils.py`: paginated S3 helpers and JSON I/O.
- `lambdas/common/manifests.py`: manifest, success marker, and payload guards.
- `lambdas/common/validation.py`: validation, normalization, dedup, quality metrics.
- `lambdas/common/logging_utils.py`: JSON logs and EMF metrics.

### Acceptance

- Unit tests cover config validation, key encoding, manifest payload limits, validation, and dedup.
- No raw data changes.
- No credentials in code or output.

## Phase 2: Raw to Bronze

### Work

- [x] Select the requested `run_id`, or discover the latest raw run by S3 `LastModified`.
- [x] Read product and category JSON pages.
- [x] Write deterministic bronze Parquet objects.
- [x] Quarantine structurally malformed records.
- [x] Write a per-run success manifest and marker.
- [x] Write failure manifests under `failures/` so retries do not overwrite success.
- [x] Verify idempotent reruns overwrite the same keys.

### Acceptance

For the existing raw run:

- 58 bronze product rows;
- 24 bronze category rows;
- 0 quarantine rows;
- raw objects unchanged (ETags/keys).

## Phase 3: Bronze to Silver

### Work

- [x] Read all successful bronze manifests for the date.
- [x] Normalize and validate each product.
- [x] Validate category membership against the raw category reference.
- [x] Quarantine invalid records with reasons.
- [x] Deduplicate by product ID using source timestamp -> ingestion timestamp -> hash.
- [x] Write canonical silver products/categories, quarantine, and quality metrics.
- [x] Write canonical snapshot manifest and success marker.
- [x] Write failures under `silver/_manifests/.../failures/`.

### Acceptance

For the existing raw run:

- 58 valid silver products;
- 0 quarantine rows;
- 0 duplicate removals;
- 5 distinct product categories;
- quality metrics show expected nulls/ranges.

## Phase 4: Silver to Gold

### Work

- [x] Require the canonical silver success marker and manifest.
- [x] Build `dim_product`, `dim_category`, and `fact_inventory`.
- [x] Build `category_metrics`, `top_expensive_products`, `low_stock_products`,
  `rating_analysis`, and `inventory_summary`.
- [x] Write a per-run gold report and canonical gold manifest/marker.
- [x] Emit gold metrics.

### Acceptance

For the existing raw run:

- `dim_product`: 58 rows;
- `dim_category`: 5 rows;
- `fact_inventory`: 58 rows;
- `category_metrics`: 5 rows;
- `low_stock_products`: 12 rows;
- total inventory value matches the source profile.

## Phase 5: Catalog Registration

### Work

- [x] Define 3 databases and 14 external Parquet tables.
- [x] Create missing databases/tables idempotently through the Glue API.
- [x] Register `ingestion_date` partitions for all tables and category partitions for bronze products.
- [x] Treat `AlreadyExistsException` as success.
- [x] Support optional schema updates with `UPDATE_CATALOG_SCHEMA=true`.
- [x] Write a catalog registration report.
- [x] Generate reviewable Athena DDL as a troubleshooting fallback, not as a permission bypass.

### Acceptance

- First registration creates databases/tables and the expected partitions.
- Second registration reports existing resources and no duplicate partitions.
- Stored location/columns/partition keys match the S3 layout.
- Athena can query a registered partition.

## Phase 6: Orchestration, Lock, IAM, Observability

### Work

- [x] Add DynamoDB lock table with TTL and owner-token conditions.
- [x] Add `lock_manager` acquire/release/renew/describe actions.
- [x] Add Step Functions workflow with retries and failure cleanup.
- [x] Add acquire conflict Choice state and release-on-failure path.
- [x] Add least-privilege IAM roles for five Lambdas and the state machine.
- [x] Add CloudWatch log groups, alarms, dashboard, and optional SNS alerts.
- [x] Add optional Athena workgroup with a 1 GiB per-query scan limit.
- [x] Deploy after explicit approval.
- [x] Run end-to-end executions and verify the lock is released.

### Acceptance

- Two simultaneous executions for the same date cannot both process. Live lock-manager conflict behavior was
  verified against DynamoDB; the Step Functions `LOCK_HELD` Choice path is covered by unit tests. A
  deliberate concurrent Step Functions failure was not triggered in the acceptance account.
- Failure path releases the lock or documents a lock leak.
- Logs are JSON and do not contain raw payloads or credentials.
- IAM roles do not grant broad admin access.

### Acceptance Evidence

- Initial execution: `pipeline-2026-11-23-exec_621943e1c5dc-3b916e09`, `SUCCEEDED`.
- Idempotent rerun: `pipeline-2026-11-23-exec_621943e1c5dc-a622c1c6`, `SUCCEEDED`.
- Live lock check: owner A acquired, owner B received `LOCK_HELD`, owner A released, table returned to `FREE`.
- Lock table was empty after both pipeline runs.
- All six CloudWatch alarms remained in `OK`.
- Log search found no credentials, reviewer fields, or raw payloads.

## Phase 7: Hardening and Documentation

### Work

- [x] Unit tests for common helpers and all handlers.
- [x] Failure, idempotency, manifest, and lock tests.
- [x] Docker test image with Python 3.12 and PyArrow 20.0.0.
- [x] Build and verify the PyArrow Lambda layer.
- [x] SAM validate/lint/build.
- [x] Documentation: README, architecture, deployment, IAM, data dictionary, testing, cost.
- [x] Athena query files and query runner.
- [x] Run Phase 0 and deploy after explicit approval.
- [ ] Optionally add an EventBridge schedule after cost/write approval.

### Acceptance Evidence

- 27 tests passed and 1 opt-in read-only test was skipped (`28 collected`) in the Docker test image.
- All eight Athena acceptance queries succeeded and returned the expected profile.
- Catalog registration created 3 databases, 14 tables, and 18 partitions; the rerun found them all existing.
- The acceptance snapshot and rerun produced the same Bronze, Silver, and Gold row counts.
- Athena workgroup `ecommerce-workgroup` is enabled with a 1 GiB per-query scan cutoff.

## Approval Gates

| Gate | Required approval |
|---|---|
| Phase 0 `--execute` | Glue/Athena write and temporary S3 Athena-result writes |
| `sam deploy` | IAM, Lambda, DynamoDB, Step Functions, CloudWatch, optional Athena workgroup |
| `start_pipeline.py --execute` | S3 data-lake writes and Glue catalog writes |
| `sam delete` / bucket cleanup | Destructive operation |

## Rollback Strategy

- Stack resources can be removed with `sam delete` only after explicit approval.
- Existing buckets are not stack resources and are not deleted by `sam delete`.
- Generated data-lake prefixes can be removed only with explicit approval and after confirming the
  canonical success markers and upstream raw data.
- Prefer rerunning the pipeline for data repair; deterministic keys make reruns safe.
