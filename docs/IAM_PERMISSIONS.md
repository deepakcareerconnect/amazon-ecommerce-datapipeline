# IAM Permissions

The deployed pipeline uses five Lambda execution roles and one Step Functions execution role. Each role is
scoped to the minimum S3 prefixes and APIs required by its function.

The AWS principal used to deploy this project currently has broad bootstrap access (for example
`AdministratorAccess`). That principal is **not** the runtime identity. Runtime roles must remain least
privilege.

## 1. Runtime Role Summary

| Role | Assumed by | Main permissions |
|---|---|---|
| `RawToBronzeRole` | `raw_to_bronze` Lambda | List raw bucket; read `raw/products/*` and `raw/categories/*`; write `bronze/*` in data lake; logs |
| `BronzeToSilverRole` | `bronze_to_silver` Lambda | List data-lake bucket; read `bronze/*`; write `silver/*`; logs |
| `SilverToGoldRole` | `silver_to_gold` Lambda | Read `silver/*`; write `gold/*`; logs |
| `RegisterCatalogRole` | `register_catalog` Lambda | Read bronze manifests/categories; write catalog report; Glue database/table/partition APIs; logs |
| `LockManagerRole` | `lock_manager` Lambda | DynamoDB item operations on the lock table; logs |
| `StateMachineRole` | Step Functions | Invoke the five pipeline Lambdas; write Step Functions log delivery |

## 2. S3 Permissions

### Raw bucket (`amazon-ecommerce-raw`)

The pipeline only reads:

```text
arn:aws:s3:::amazon-ecommerce-raw/raw/products/*
arn:aws:s3:::amazon-ecommerce-raw/raw/categories/*
```

`RawToBronzeRole` also has `s3:ListBucket` on the bucket to discover run prefixes. There is no
`s3:PutObject`, `s3:DeleteObject`, or bucket-level mutation permission for raw data.

### Data-lake bucket (`amazon-ecommerce-data-lake`)

| Role | Read | Write |
|---|---|---|
| `RawToBronzeRole` | none | `bronze/*` |
| `BronzeToSilverRole` | `bronze/*` | `silver/*` |
| `SilverToGoldRole` | `silver/*` | `gold/*` |
| `RegisterCatalogRole` | `bronze/_manifests/*`, `bronze/categories/*` | `gold/reports/catalog_registration/*` |

`BronzeToSilverRole` and `RegisterCatalogRole` receive `s3:ListBucket` on the data-lake bucket because they
use paginated listing to discover manifests, partitions, or prefixes. `SilverToGoldRole` reads exact object
keys from the silver manifest and only needs `s3:GetObject`. `RawToBronzeRole` only writes to `bronze/*` and
does not need to list the data-lake bucket.

No runtime role has `s3:DeleteObject` or bucket-level administration.

## 3. Glue Data Catalog Permissions

`RegisterCatalogRole` has:

```text
glue:CreateDatabase
glue:GetDatabase
glue:CreateTable
glue:GetTable
glue:UpdateTable
glue:BatchCreatePartition
```

Scoped resources:

```text
arn:aws:glue:<region>:<account>:catalog
arn:aws:glue:<region>:<account>:database/ecommerce_bronze
arn:aws:glue:<region>:<account>:database/ecommerce_silver
arn:aws:glue:<region>:<account>:database/ecommerce_gold
arn:aws:glue:<region>:<account>:table/ecommerce_bronze/*
arn:aws:glue:<region>:<account>:table/ecommerce_silver/*
arn:aws:glue:<region>:<account>:table/ecommerce_gold/*
```

There are intentionally no permissions for:

- Glue Crawlers (`glue:CreateCrawler`, `glue:StartCrawler`, etc.);
- Glue ETL Jobs (`glue:CreateJob`, `glue:StartJobRun`, etc.);
- arbitrary databases or tables outside the three project databases.

If `CreateTable` or `BatchCreatePartition` is denied, fix the Glue permission or the caller policy. Do not
use an Athena `CREATE TABLE` statement to bypass the catalog write permission.

## 4. DynamoDB Permissions

`LockManagerRole` has, on the project lock table only:

```text
dynamodb:PutItem
dynamodb:GetItem
dynamodb:DeleteItem
dynamodb:UpdateItem
```

The lock table has:
- partition key `lock_key` (string);
- TTL attribute `expires_at_epoch` (epoch seconds);
- on-demand billing;
- SSE enabled.

The runtime does not need table administration or `DescribeTable`.

## 5. CloudWatch Logs Permissions

Lambda roles receive:

```text
logs:CreateLogStream
logs:PutLogEvents
```

on the matching `/aws/lambda/<function-name>:*` log group. The log groups and retention are created by the
SAM stack, so `logs:CreateLogGroup` is not required at runtime.

The Step Functions role receives log-delivery permissions:

```text
logs:CreateLogDelivery
logs:GetLogDelivery
logs:UpdateLogDelivery
logs:DeleteLogDelivery
logs:ListLogDeliveries
logs:PutResourcePolicy
logs:DescribeResourcePolicies
logs:DescribeLogGroups
```

on `*`, which is common for Step Functions log delivery. If an account policy permits, scope these to the
pipeline log group.

## 6. Step Functions Invocation Permissions

`StateMachineRole` can invoke only the five pipeline functions. Both unqualified and qualified function
ARNs are included so the optimized Lambda integration works with the default function ARN:

```text
arn:aws:lambda:<region>:<account>:function:<function-name>
arn:aws:lambda:<region>:<account>:function:<function-name>:*
```

It cannot invoke arbitrary Lambda functions.

## 7. Deployment Principal Permissions

The operator or CI role that runs `sam deploy` needs permissions to create and manage:

- CloudFormation stacks and changesets;
- IAM roles and inline policies (named IAM capability);
- Lambda functions, layers, and log groups;
- DynamoDB tables;
- Step Functions state machines;
- CloudWatch alarms and dashboards;
- Athena workgroups (if enabled);
- SNS topics/subscriptions (if alerts are enabled);
- an S3 artifact bucket if SAM uses `resolve_s3=true`.

This is broader than the runtime permissions. Review the CloudFormation changeset before confirming.

## 8. Phase 0 Smoke Test Permissions

`scripts/phase0_catalog_smoke.py --execute` uses the caller's credentials and requires temporary:

```text
glue:CreateDatabase
glue:CreateTable
glue:BatchCreatePartition
glue:GetTable
glue:GetPartition
glue:DeletePartition
glue:DeleteTable
glue:DeleteDatabase
athena:StartQueryExecution
athena:GetQueryExecution
athena:GetQueryResults
s3:PutObject/GetObject on the Athena result prefix
```

These test resources are deleted by the script unless `--keep` is used. The smoke test is a diagnostic,
not a production runtime permission.

## 9. Secret Handling

- No AWS access keys, session tokens, database passwords, or account identifiers are hardcoded.
- Lambdas use their execution role through the AWS SDK default credential provider.
- The helper scripts use the local AWS profile/role; they do not write credentials to disk.
- Do not put raw product payloads or review data into metric dimensions or log messages.
- Use `AWS_PROFILE`, SSO, or an assumed role rather than long-lived credentials where possible.

## 10. Least-Privilege Review Checklist

Verified for the 2026-12-06 acceptance deployment:

- [x] Runtime roles do not have `AdministratorAccess`.
- [x] Raw bucket has no runtime write permission.
- [x] No runtime role can create or start Glue crawlers/jobs.
- [x] Glue actions are limited to the three project databases and tables.
- [x] DynamoDB actions are limited to the lock table.
- [x] Step Functions can invoke only the pipeline functions.
- [x] CloudWatch log retention is configured.
- [x] Phase 0 results confirm Glue and Athena writes.
- [x] Changeset review confirms no unexpected IAM resources.
