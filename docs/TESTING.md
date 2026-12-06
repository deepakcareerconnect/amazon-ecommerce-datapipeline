# Testing

## 1. Test Strategy

The test suite is designed to verify behavior, not just happy-path execution. It covers:

- deterministic key generation and run-context validation;
- PyArrow schemas and Glue catalog specs staying in sync;
- raw JSON parsing, bronze object layout, and manifest commits;
- silver validation, quarantine, and deterministic deduplication;
- gold dimensions, facts, and analytics;
- idempotent reruns and failure-manifest behavior;
- DynamoDB lock acquisition, conflict handling, ownership, release, and stale recovery;
- Glue Catalog registration with mocked AWS services;
- Step Functions payload-size guards;
- an opt-in read-only check against the real raw bucket.

AWS integration tests are opt-in and read-only by default. The default suite never writes to AWS.

## 2. Current Results

Run on the Docker Python 3.12 test image:

```text
27 passed, 1 skipped (28 collected)
```

The skipped test is the opt-in real-AWS read-only integration check. The default suite uses `moto` to mock
S3, DynamoDB, and Glue.

The Docker test image uses **PyArrow 20.0.0**, matching the Lambda layer, and Python 3.12.

## 3. Run the Tests

### Recommended path on Windows

The local Windows environment currently blocks a native PyArrow `_parquet` DLL. Use Docker:

```powershell
docker build -f Dockerfile.test -t ecommerce-pipeline-tests .
docker run --rm ecommerce-pipeline-tests
```

To see the skip reason and summary:

```powershell
docker run --rm ecommerce-pipeline-tests python -m pytest -q -rs
```

### If native PyArrow works on the host

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pytest -q -rs
```

### Opt-in read-only AWS check

This only lists raw objects; it does not write data:

```powershell
$env:RUN_AWS_INTEGRATION = "1"
$env:AWS_REGION = "ap-south-1"
$env:RAW_BUCKET = "amazon-ecommerce-raw"
.\.venv\Scripts\python.exe -m pytest tests/integration/test_real_raw_readonly.py -q -s
```

Do not enable this in normal CI unless read-only credentials and a controlled account are available.

## 4. Test Coverage by Area

| Test file | What it proves |
|---|---|
| `tests/test_common.py` | Run-context validation, raw key parsing/encoding, latest-run selection by `LastModified`, product normalization/hash, quarantine reasons, dedup precedence, payload guard. |
| `tests/test_raw_to_bronze.py` | Deterministic bronze partitions and manifest, malformed-record quarantine, discovered-run-ID failure manifests, failure when no products exist, failed retry does not overwrite a previous success manifest. |
| `tests/test_bronze_to_silver.py` | Dedup and quarantine behavior, failure does not replace the last successful canonical snapshot, successful bronze marker and manifest required. |
| `tests/test_silver_to_gold.py` | Dimensions/fact/analytics counts and content, gold refuses to run without a silver success marker. |
| `tests/test_register_catalog.py` | Catalog specs match PyArrow schemas, databases/tables/partitions are created idempotently. |
| `tests/test_lock_manager.py` | Acquire, conflict, `raise_on_conflict=false`, owner check, release, stale-lock recovery, same-owner retry. |
| `tests/test_tools.py` | Athena query runner emits quoted SQL string literals and escapes embedded quotes. |
| `tests/integration/test_real_raw_readonly.py` | Real raw bucket has the expected `raw/products/...` layout (skipped unless enabled). |

## 5. Deterministic Test Data

`tests/conftest.py` provides:

- a fixed `ingestion_date` of `2026-11-23`;
- a fixed run ID;
- DummyJSON-shaped products with category, price, stock, rating, discount, tags, and metadata;
- helpers to place raw product/category JSON into a mocked raw bucket;
- a mocked data-lake bucket and lock table.

Tests use fixed timestamps and hashes where recency/tie-break behavior is under test, so results do not
depend on wall-clock time or test ordering.

## 6. Failure and Idempotency Tests

### Failure manifests

- A failed bronze retry writes `bronze/_manifests/.../failures/run_id=<run>.json`.
- A successful bronze manifest at the canonical run path is not overwritten by the failed retry.
- Silver and gold failure manifests live under their own `failures/` prefixes.
- Downstream tasks require successful markers/manifests, not just the presence of data files.

### Idempotency

- Re-running the same raw run writes the same deterministic bronze keys.
- Re-running silver writes the same canonical silver snapshot keys.
- Re-running gold writes the same canonical gold snapshot keys.
- Re-running catalog registration treats existing tables/partitions as success.

### Lock behavior

- A live lock owned by another execution is rejected.
- The same owner may retry acquire.
- An expired lease can be recovered.
- Release is conditional on the owner token.
- The Step Functions mode can receive `LOCK_HELD` without raising, enabling a Choice state.

## 7. Contract Tests

`tests/test_register_catalog.py` checks that each Glue `TableSpec` matches the corresponding PyArrow
schema:

- column names and order;
- type mapping (`bigint`, `double`, `string`, `boolean`, `timestamp`, `array<string>`);
- partition keys.

This prevents the writer, reader, and catalog definitions from drifting apart.

## 8. What Is Not Tested by Default

- Real AWS Glue Catalog writes.
- Real Athena query execution and scan cost.
- Real Step Functions execution and IAM enforcement.
- A deliberate live concurrent Step Functions conflict; the lock behavior itself is unit-tested.
- Large-volume throughput or Lambda memory tuning.
- S3 cross-region replication or lifecycle behavior.
- Malicious/adversarial input beyond the documented validation rules.

The deployed account was verified separately with the Phase 0 smoke test and the post-deployment acceptance
checklist below. The default unit suite remains isolated from AWS.

## 9. Phase 0 Smoke Test

Dry run:

```powershell
.\.venv\Scripts\python.exe scripts/phase0_catalog_smoke.py --partition-value 2026-11-23
```

After explicit AWS write approval:

```powershell
.\.venv\Scripts\python.exe scripts/phase0_catalog_smoke.py --partition-value 2026-11-23 --execute
```

The smoke test verifies direct `glue:CreateDatabase`, `glue:CreateTable`, `glue:BatchCreatePartition`,
`glue:GetTable`, and `glue:GetPartition`, then runs Athena `SHOW PARTITIONS`. It cleans up temporary
resources unless `--keep` is used. It does not use Athena DDL or a crawler.

Result on 2026-12-06: passed. Athena query `8ed7fe80-7867-485a-a311-834488c2e94e` returned
`ingestion_date=2026-11-23`; the temporary Glue resources and smoke-result S3 prefix were removed.

## 10. Post-Deployment Acceptance Checklist

For `ingestion_date=2026-11-23`, `run_id=exec_621943e1c5dc`, the deployed `ecommerce-datapipeline-dev`
stack produced:

- [x] Step Functions execution reaches `SUCCEEDED`.
  - Initial: `pipeline-2026-11-23-exec_621943e1c5dc-3b916e09`.
  - Idempotent rerun: `pipeline-2026-11-23-exec_621943e1c5dc-a622c1c6`.
- [x] Bronze product rows = 58.
- [x] Bronze category rows = 24.
- [x] Silver valid products = 58.
- [x] Silver quarantine = 0.
- [x] Silver duplicates removed = 0.
- [x] Gold `dim_product` = 58.
- [x] Gold `dim_category` = 5.
- [x] Gold `fact_inventory` = 58.
- [x] Gold `category_metrics` = 5.
- [x] Gold `low_stock_products` = 12.
- [x] `inventory_summary` row count = 1.
- [x] `top_expensive_products` row count = 15 and `rating_analysis` row count = 25.
- [x] Glue partitions exist for the date and product categories.
  - 3 databases, 14 tables, and 18 partitions; rerun reported all as existing.
- [x] Lock item is released after success.
- [x] Live lock conflict is rejected at the lock-manager level.
  - Owner A acquired `snapshot#2026-11-23`; owner B received `LOCK_HELD`; owner A released the lock and
    the table returned to `FREE`.
- [ ] A deliberate concurrent Step Functions failure was not triggered.
  - The `LOCK_HELD` Choice path is covered by lock-manager unit tests; the live check above avoids
    intentionally setting the pipeline-failure alarm.
- [x] CloudWatch logs contain no credentials or full raw payloads.
- [x] Athena workgroup scan limit is active (1 GiB per query, enforcement enabled).
- [x] All eight saved Athena queries succeeded with the expected profile.

## 11. Test Command Reference

```powershell
# Build test image
docker build -f Dockerfile.test -t ecommerce-pipeline-tests .

# Run default suite
docker run --rm ecommerce-pipeline-tests

# Show skip summary
docker run --rm ecommerce-pipeline-tests python -m pytest -q -rs

# Only unit tests
docker run --rm ecommerce-pipeline-tests python -m pytest tests -q --ignore=tests/integration

# Compile-check Python sources
.\.venv\Scripts\python.exe -m compileall -q lambdas scripts tests

# Validate SAM and build
docker run --rm -v "${PWD}:/workspace" -w /workspace `
  public.ecr.aws/sam/build-python3.12:latest `
  bash -lc "sam validate --lint --template-file infrastructure/template.yaml && sam build --config-file samconfig.toml"
```
