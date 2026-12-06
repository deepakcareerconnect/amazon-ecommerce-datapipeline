# Amazon E-commerce Data Pipeline

A production-style, serverless **medallion data pipeline** on AWS for DummyJSON e-commerce data.
It preserves the existing raw ingestion job and adds an idempotent, observable batch pipeline:

```text
Existing ingestion
      |
      v
s3://amazon-ecommerce-raw/raw/{products,categories}/...
      |
      v
Step Functions  ->  DynamoDB snapshot lock
      |
      +--> raw_to_bronze Lambda  -> bronze Parquet
      +--> bronze_to_silver Lambda -> validated / deduplicated silver Parquet
      +--> silver_to_gold Lambda -> dimensions, fact, and analytics Parquet
      +--> register_catalog Lambda -> Glue Data Catalog tables + partitions
      |
      v
Athena / Glue Data Catalog / CloudWatch
```

The new pipeline deliberately does **not** use Glue ETL Jobs or Glue Crawlers. Catalog registration is
performed directly through the Glue Data Catalog API, and every layer is committed with an S3 manifest
and success marker. Existing ingestion code is preserved and is not invoked by this stack.

## Current Status

- Local implementation is complete.
- `27` tests pass in the Docker test environment; the opt-in real-AWS read-only test is skipped by default.
- The PyArrow Lambda layer was built and verified with `pyarrow==20.0.0`.
- SAM template validation and `sam build` succeed in the SAM Python 3.12 image.
- The Phase 0 Glue/Athena smoke test passed on 2026-12-06.
- The `ecommerce-datapipeline-dev` stack is deployed in `ap-south-1`; the end-to-end acceptance run and an
  idempotent rerun both reached `SUCCEEDED`.
- Acceptance results: Bronze 58 products / 24 categories; Silver 58 valid / 0 quarantine / 0 duplicates;
  Gold `dim_product` 58, `dim_category` 5, `fact_inventory` 58, `category_metrics` 5, and
  `low_stock_products` 12.
- Future deployments, data-lake writes, and destructive cleanup still require explicit operator approval.

## What This Demonstrates

- Lambda packaging with a versioned PyArrow layer.
- S3 medallion architecture with deterministic keys and commit markers.
- PyArrow Parquet schemas shared by writing, reading, and Glue registration.
- Data validation, quarantine, quality metrics, and deterministic deduplication.
- Idempotent reruns and safe failure handling.
- Direct Glue Data Catalog writes without crawlers or Athena DDL.
- Step Functions orchestration with a DynamoDB concurrency lock.
- Least-privilege IAM roles and structured CloudWatch logging/metrics.
- Athena analytical queries with partition-filtered scans.
- Cost, testing, deployment, and data dictionary documentation.

## Repository Layout

```text
.
├── ingestion/                  Existing ingestion application (preserved)
├── lambdas/
│   ├── common/                 Shared config, S3, Parquet, manifest, schema, validation code
│   ├── raw_to_bronze/          Raw JSON discovery -> bronze Parquet
│   ├── bronze_to_silver/       Validation -> deterministic silver snapshot
│   ├── silver_to_gold/         Dimensions, fact_inventory, analytics
│   ├── register_catalog/       Idempotent Glue databases/tables/partitions
│   └── lock_manager/           DynamoDB snapshot lock operations
├── infrastructure/
│   ├── template.yaml           SAM stack
│   ├── statemachine/           Step Functions ASL
│   └── athena/                 DDL fallback and analytical SQL
├── layers/pyarrow-layer.zip    Generated Lambda layer (ignored by git)
├── scripts/                    Layer build, pipeline start, Athena runner, Phase 0 smoke test
├── tests/                      Unit, failure, idempotency, and opt-in read-only AWS tests
└── docs/                       Architecture and operational documentation
```

## Quick Start

### 1. Run the test suite (recommended on Windows)

The host environment blocks a native PyArrow DLL used by Parquet. The Linux Docker test image is the
canonical test path:

```powershell
docker build -f Dockerfile.test -t ecommerce-pipeline-tests .
docker run --rm ecommerce-pipeline-tests
```

### 2. Build and verify the PyArrow layer

```powershell
powershell -File scripts/build_lambda_layer.ps1
```

The build runs inside `public.ecr.aws/sam/build-python3.12:latest`, installs `pyarrow==20.0.0`, verifies
Parquet read/write, and writes `layers/pyarrow-layer.zip`.

### 3. Validate and build the SAM application

```powershell
docker run --rm -v "${PWD}:/workspace" -w /workspace `
  public.ecr.aws/sam/build-python3.12:latest `
  bash -lc "sam validate --lint --template-file infrastructure/template.yaml && sam build --config-file samconfig.toml"
```

### 4. Run Phase 0 catalog smoke test (AWS write approval required)

```powershell
.\.venv\Scripts\python.exe scripts\phase0_catalog_smoke.py --partition-value 2026-11-23
.\.venv\Scripts\python.exe scripts\phase0_catalog_smoke.py --partition-value 2026-11-23 --execute
```

The first command is a dry run. The second creates and removes a temporary Glue database/table/partition
and executes a `SHOW PARTITIONS` query in Athena. It requires Glue and Athena write permissions.
The smoke test has already passed in the development account; rerun it only with approval.

### 5. Deploy (approval required)

See [docs/AWS_DEPLOYMENT.md](docs/AWS_DEPLOYMENT.md). The SAM stack creates Lambda functions, IAM roles,
a layer, a Step Functions state machine, a DynamoDB lock table, CloudWatch resources, and an optional
Athena workgroup. It does **not** create or modify the two existing data buckets. The stack is currently
deployed as `ecommerce-datapipeline-dev`; the same commands can be used for an approved update.

### 6. Start a pipeline execution

```powershell
$env:STATE_MACHINE_ARN = "<PipelineStateMachineArn>"
.\.venv\Scripts\python.exe scripts\start_pipeline.py --ingestion-date 2026-11-23 --run-id exec_621943e1c5dc
```

The script is a dry run unless `--execute` is supplied. After deployment, set `STATE_MACHINE_ARN` or
pass `--state-machine-arn`; add `--execute --wait` to start and follow the execution.

## Expected Acceptance Counts

For the existing raw run on `ingestion_date=2026-11-23`, `run_id=exec_621943e1c5dc`:

| Result | Expected |
|---|---:|
| Bronze product rows | 58 |
| Bronze category rows | 24 |
| Silver valid products | 58 |
| Silver quarantine rows | 0 |
| Silver duplicate removals | 0 |
| Gold `dim_product` | 58 |
| Gold `dim_category` | 5 |
| Gold `fact_inventory` | 58 |
| Gold `category_metrics` | 5 |
| Gold `low_stock_products` | 12 |
| Gold `inventory_summary` | 1 |
| Gold `top_expensive_products` | 15 |
| Gold `rating_analysis` | 25 |

The category count is the number of categories represented by products; the raw category reference contains
24 values.

## Documentation

- [Architecture](docs/ARCHITECTURE.md)
- [Implementation plan](docs/IMPLEMENTATION_PLAN.md)
- [AWS deployment](docs/AWS_DEPLOYMENT.md)
- [IAM permissions](docs/IAM_PERMISSIONS.md)
- [Data dictionary](docs/DATA_DICTIONARY.md)
- [Testing](docs/TESTING.md)
- [Cost estimation](docs/COST_ESTIMATION.md)
- [Athena DDL and queries](infrastructure/athena/README.md)

## Safety and Approval Gates

- Existing raw data and the ingestion application are treated as immutable inputs.
- No AWS writes are performed by the test suite.
- `scripts/phase0_catalog_smoke.py` and `scripts/start_pipeline.py` are dry-run by default and require
  `--execute`.
- Future deployments, destructive cleanup, and additional AWS writes require explicit operator approval.
  The acceptance deployment documented above was approved and completed on 2026-12-06.
- Credentials and secrets are never logged or committed.
