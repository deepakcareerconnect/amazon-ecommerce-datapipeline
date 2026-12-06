# AWS Deployment

This guide describes the deployment sequence for the SAM stack in `infrastructure/template.yaml`.

**Deployment status:** `ecommerce-datapipeline-dev` was deployed in `ap-south-1` on 2026-12-06 after
reviewing the SAM-generated changeset. The Phase 0 smoke test passed, the acceptance execution reached
`SUCCEEDED`, and an idempotent rerun also succeeded. Every additional AWS write still requires explicit
approval.

## 1. Preconditions

- AWS Region: `ap-south-1`.
- Existing buckets:
  - `amazon-ecommerce-raw` (read-only input)
  - `amazon-ecommerce-data-lake` (pipeline output)
- Existing raw run used for acceptance:
  - `ingestion_date=2026-11-23`
  - `run_id=exec_621943e1c5dc`
- AWS CLI credentials with permission to create the stack resources.
- Docker Desktop for Windows is available.
- SAM CLI `1.174.1` is available in `public.ecr.aws/sam/build-python3.12:latest`.
- Python 3.12 virtual environment for the helper scripts.

The deployment principal may have broad bootstrap permissions, but the deployed runtime roles are
least-privilege and documented in [IAM_PERMISSIONS.md](IAM_PERMISSIONS.md).

## 2. Build the PyArrow Layer

The layer must exist before packaging:

```powershell
powershell -File scripts/build_lambda_layer.ps1
```

Expected output includes:

```text
Verified pyarrow 20.0.0 with Parquet read/write
layers/pyarrow-layer.zip: 41.3 MiB
Uncompressed payload: 136.8 MiB
```

The generated ZIP is ignored by git and must be rebuilt from `requirements-lambda.txt`.

## 3. Validate and Build SAM

Using the SAM Python 3.12 image keeps the toolchain consistent on Windows:

```powershell
docker run --rm `
  -v "${PWD}:/workspace" `
  -w /workspace `
  public.ecr.aws/sam/build-python3.12:latest `
  bash -lc "sam validate --lint --template-file infrastructure/template.yaml && sam build --config-file samconfig.toml"
```

The build should report:
- all five functions built;
- `.aws-sam/build/template.yaml` generated;
- no template lint errors.

Review the generated template and `git diff` before deploying.

## 4. Phase 0: Catalog Smoke Test

Run the dry run first:

```powershell
.\.venv\Scripts\python.exe scripts\phase0_catalog_smoke.py --partition-value 2026-11-23
```

After explicit approval for temporary Glue/Athena/S3 writes:

```powershell
.\.venv\Scripts\python.exe scripts\phase0_catalog_smoke.py --partition-value 2026-11-23 --execute
```

The script:
- creates `ecommerce_smoke_<suffix>` and `smoke_partitioned`;
- creates one partition;
- reads the table and partition back;
- runs `SHOW PARTITIONS` through Athena;
- deletes the temporary resources unless `--keep` is used.

If this fails with `AccessDeniedException` or `InvalidRequestException`, record the exact API and error
before deploying the stack. Do not work around a denied Glue Catalog write by using Athena DDL.

Acceptance result: the smoke test created `ecommerce_smoke_18876268`, registered and read back partition
`ingestion_date=2026-11-23`, and Athena query `8ed7fe80-7867-485a-a311-834488c2e94e` returned
`ingestion_date=2026-11-23`. The temporary Glue resources and the smoke-test Athena result objects were
removed after verification.

## 5. Deploy the Stack

Review the changeset before confirming. For a named profile, also add `-e AWS_PROFILE=<profile>`:

```powershell
docker run -it --rm `
  -v "${PWD}:/workspace" `
  -v "$($HOME)\.aws:/root/.aws:ro" `
  -e AWS_REGION=ap-south-1 `
  -w /workspace `
  public.ecr.aws/sam/build-python3.12:latest `
  bash -lc "sam deploy --config-file samconfig.toml"
```

For non-interactive review, add `--no-confirm-changeset --no-execute-changeset`, inspect the changeset,
then execute only after approval:

```powershell
aws cloudformation execute-change-set `
  --stack-name ecommerce-datapipeline-dev `
  --change-set-name <reviewed-change-set-name> `
  --region ap-south-1
```

`samconfig.toml` uses:

- stack name: `ecommerce-datapipeline-dev`
- region: `ap-south-1`
- `CAPABILITY_NAMED_IAM`
- `confirm_changeset = true`
- `resolve_s3 = true` for SAM artifact packaging

The stack creates:

- five Lambda functions and their IAM roles;
- one Lambda layer;
- one Standard Step Functions state machine and role;
- one DynamoDB lock table with TTL;
- CloudWatch log groups, six alarms, and one dashboard;
- an optional Athena workgroup with a 1 GiB per-query scan limit;
- optional SNS topic/subscription when `AlertEmail` is non-empty.

The stack does **not** create, modify, or delete the two existing S3 buckets.

The reviewed acceptance changeset created 28 resources: five Lambda functions and roles, the PyArrow layer,
one Step Functions state machine and role, the DynamoDB lock table, six alarms, one dashboard, six log
groups, and the Athena workgroup. The stack completed with `CREATE_COMPLETE`.

### Deployment Parameters

| Parameter | Default | Notes |
|---|---|---|
| `ProjectName` | `ecommerce-datapipeline` | Resource name prefix |
| `EnvironmentName` | `dev` | Environment tag/config |
| `RawBucketName` | `amazon-ecommerce-raw` | Existing raw bucket |
| `DataLakeBucketName` | `amazon-ecommerce-data-lake` | Existing data-lake bucket |
| `LowStockThreshold` | `20` | Gold low-stock flag |
| `TopProductsPerCategory` | `3` | Gold top-N analytics |
| `LogRetentionDays` | `14` | CloudWatch log retention |
| `LockLeaseSeconds` | `7200` | DynamoDB lock lease |
| `AlertEmail` | empty | Optional SNS email |
| `CreateAthenaWorkGroup` | `true` | Set `false` if the workgroup already exists |
| `AthenaWorkGroupName` | `ecommerce-workgroup` | Must be unique in the account/region |
| `AthenaResultsPrefix` | `athena-results/` | Prefix in the data-lake bucket |
| `UpdateCatalogSchema` | `false` | Opt in to Glue table schema updates |

If an existing `ecommerce-workgroup` exists, set `CreateAthenaWorkGroup=false` or change
`AthenaWorkGroupName` before deployment.

## 6. Post-Deployment Verification

### 6.1 Stack outputs

```powershell
aws cloudformation describe-stacks `
  --stack-name ecommerce-datapipeline-dev `
  --region ap-south-1 `
  --query "Stacks[0].Outputs"
```

Expected outputs include the state machine ARN, lock table, layer ARN, and Athena workgroup.

### 6.2 Start a dry run

```powershell
$env:STATE_MACHINE_ARN = "<PipelineStateMachineArn>"
.\.venv\Scripts\python.exe scripts\start_pipeline.py `
  --ingestion-date 2026-11-23 `
  --run-id exec_621943e1c5dc
```

### 6.3 Execute after approval

```powershell
.\.venv\Scripts\python.exe scripts\start_pipeline.py `
  --state-machine-arn $env:STATE_MACHINE_ARN `
  --ingestion-date 2026-11-23 `
  --run-id exec_621943e1c5dc `
  --execute `
  --wait
```

Expected terminal state: `SUCCEEDED`.

Acceptance executions:

- `pipeline-2026-11-23-exec_621943e1c5dc-3b916e09` — initial run, `SUCCEEDED`;
- `pipeline-2026-11-23-exec_621943e1c5dc-a622c1c6` — idempotent rerun, `SUCCEEDED`.

Both executions released the `snapshot#2026-11-23` lock and produced the same row counts. A direct live
lock-manager check also confirmed that a second owner receives `LOCK_HELD` while the first owner holds the
lock; the first owner then released it successfully.

### 6.4 Verify S3 commit markers

```powershell
aws s3 ls s3://amazon-ecommerce-data-lake/bronze/_manifests/ingestion_date=2026-11-23/ --recursive
aws s3 ls s3://amazon-ecommerce-data-lake/silver/_SUCCESS/
aws s3 ls s3://amazon-ecommerce-data-lake/gold/_SUCCESS/
```

### 6.5 Verify Glue tables and partitions

```powershell
aws glue get-databases --region ap-south-1
aws glue get-tables --database-name ecommerce_gold --region ap-south-1
aws glue get-partitions --database-name ecommerce_gold --table-name fact_inventory --region ap-south-1
```

### 6.6 Run Athena acceptance queries

```powershell
.\.venv\Scripts\python.exe scripts\run_athena_queries.py `
  --database ecommerce_gold `
  --query-file infrastructure\athena\queries\06_inventory_summary.sql `
  --ingestion-date 2026-11-23 `
  --workgroup ecommerce-workgroup `
  --output-location s3://amazon-ecommerce-data-lake/athena-results/ `
  --execute
```

Expected acceptance counts are listed in [TESTING.md](TESTING.md).

### 6.7 Acceptance results

The deployed pipeline produced:

| Result | Observed |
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

The second catalog registration reported all three databases, all 14 tables, and all 18 partitions as
existing, with no duplicates. The Athena workgroup is enabled with the 1 GiB per-query scan cutoff.

## 7. Operations

### Lock inspection

```powershell
aws dynamodb get-item `
  --table-name ecommerce-datapipeline-locks `
  --key '{"lock_key":{"S":"snapshot#2026-11-23"}}' `
  --region ap-south-1
```

A stale lock can be recovered by waiting for `expires_at_epoch` to pass, or by manually deleting the item
after approval. Do not remove a live lock owned by another execution.

### CloudWatch

- Lambda log groups: `/aws/lambda/ecommerce-datapipeline-*`
- Step Functions logs: `/aws/vendedlogs/states/ecommerce-datapipeline-pipeline`
- Dashboard: `ecommerce-datapipeline-pipeline`
- EMF namespace: `EcommercePipeline`

### Reruns

Rerunning the same date/run overwrites deterministic bronze paths and canonical silver/gold snapshots.
Failed runs write failure manifests under `failures/`; the last successful canonical manifest is retained.
`start_pipeline.py` adds a short random suffix to Step Functions execution names so intentional reruns
do not collide with the 90-day execution-name retention window.

## 8. Rollback and Cleanup

- To roll back the application stack:

  ```powershell
  sam delete --stack-name ecommerce-datapipeline-dev --region ap-south-1
  ```

  This is destructive and requires explicit approval. It does not delete the existing S3 buckets.

- To remove generated data-lake prefixes, first confirm the canonical success markers and obtain explicit
  approval. Prefer an S3 versioning/lifecycle policy over bulk deletion.

- The PyArrow layer has `RetentionPolicy: Retain`; confirm whether the layer should be removed separately
  after stack deletion.

## 9. Known Deployment Risks

- A pre-existing Athena workgroup named `ecommerce-workgroup` will cause stack creation to fail.
- The deployer must have permission to create named IAM roles and attach the policies shown in
  [IAM_PERMISSIONS.md](IAM_PERMISSIONS.md).
- `sam deploy` creates an artifact bucket if `resolve_s3=true`; review the changeset and cost impact.
- The Glue Catalog write path was verified by the Phase 0 smoke test and by the acceptance pipeline.
- Step Functions logging includes execution data; review data sensitivity before production use.
- The current v1 writes one canonical Parquet file per table per date; this is intentional for the current
  data size.
