# Cost Estimation

> **Indicative only.** AWS pricing changes by region and over time. Verify current prices in the
> AWS Pricing Calculator for `ap-south-1` (Mumbai) before approving a deployment. This estimate excludes
> the existing ingestion job and any long-term raw-data retention costs.

## 1. Cost Drivers

The pipeline is serverless and has no always-on compute. The main potential costs are:

1. **Athena bytes scanned** — usually the largest variable cost if analysts run broad queries.
2. **S3 storage and requests** — small for the current dataset; grows with retained bronze history.
3. **CloudWatch Logs** — proportional to Lambda/Step Functions log volume and retention.
4. **Lambda and Step Functions** — tiny at the expected run rate; likely covered by free tiers.
5. **Glue Data Catalog, DynamoDB, SNS, CloudWatch alarms/dashboards** — effectively free or cents at this scale.

The design deliberately avoids Glue ETL Jobs, Glue Crawlers, Spark, EMR, and Redshift, which would add
significant hourly or DPU-hour costs.

## 2. Assumptions

| Assumption | Value |
|---|---|
| Region | `ap-south-1` (Mumbai) |
| Pipeline executions | 30 per month (one per day) |
| Lambda memory | 512 MB |
| Lambda duration per function | ~2–5 seconds; catalog ~5 seconds |
| Step Functions type | Standard |
| State transitions per execution | ~12–16 |
| Athena queries | 8 saved queries per day for acceptance/monitoring |
| Athena bytes scanned | ~10 MB per query in the normal case; workgroup cap 1 GiB |
| New data-lake storage | < 1 GB/month for the current dataset |
| Log retention | 14 days |
| Existing buckets | Not charged to this stack; storage already exists |

## 3. Monthly Estimate: Normal v1 Usage

| Service | Estimate | Notes |
|---|---:|---|
| Lambda | **$0.00** | ~150 invocations and ~375 GB-s/month, below the always-free 1M requests / 400,000 GB-s tier. |
| Step Functions | **$0.00** | ~450 transitions/month, below the 4,000 free transitions. |
| S3 storage | **$0.01–$0.05** | New Parquet, manifests, reports, and Athena results; existing raw storage excluded. |
| S3 requests | **$0.01** | Small PUT/GET/LIST volume. |
| Athena | **$0.01–$1.20** | Normal scans are far below 1 GiB; worst case is 8 queries/day × 1 GiB × 30 days ≈ $1.17 at $5/TB. |
| Glue Data Catalog | **$0.00** | Well below the first-million-object/request free tier. |
| DynamoDB | **$0.00** | A few lock operations per run; on-demand and tiny. |
| CloudWatch Logs | **$0.00–$0.10** | Low log volume and 14-day retention. |
| CloudWatch alarms | **$0.00** | 6 alarms; first 10 alarms are free. |
| CloudWatch dashboard | **$0.00** | 1 dashboard; first 3 are free. |
| SNS email alerts | **$0.00** | Optional; negligible volume. |
| SAM artifact bucket | **$0.00–$0.01** | Small build/layer artifacts. |
| Data transfer | **$0.00** | Same-region S3/Athena/Lambda traffic. |
| **Indicative total** | **<$2/month** | Excludes existing raw ingestion and long-term raw storage. |

At the current data size, the practical bill impact is likely under **$1–$2 per month**.

## 4. Scenario Table

These scenarios are useful for approval and capacity planning. They assume the v1 architecture and no
Glue/Spark/EMR.

| Scenario | Runs/month | Athena scanned | Approx. incremental cost |
|---|---:|---:|---:|
| Light / demo | 30 | 2 GB | **<$1** |
| Regular portfolio use | 30 | 20 GB | **~$0.10–$1.20** |
| Busy test account | 300 | 200 GB | **~$1–$3** |
| Heavy analyst use | 300 | 1 TB | **~$5–$8** |
| Stress test | 1,000 | 10 TB | **~$50+** |

Athena dominates at higher volumes: **$5 per TB scanned**. A 1 GiB per-query workgroup limit caps a single
query at roughly **$0.005**.

## 5. Service-Specific Notes

### Lambda

- Five functions, each invoked once per successful run (plus retries).
- 512 MB × ~5 seconds × 5 functions ≈ 12.5 GB-s per run.
- 30 runs ≈ 375 GB-s/month, far below the 400,000 GB-s free tier.
- Increasing memory may reduce duration; test before optimizing.

### Step Functions

- Standard workflows are billed per state transition.
- A successful run uses roughly 12–16 transitions including lock acquire/release.
- 30 runs ≈ 450 transitions/month, below the 4,000 free tier.
- Standard is chosen for auditability. Express workflows are cheaper at very high volume but have
  different execution-history and integration semantics.

### Athena

- Billing is based on data scanned, not rows returned.
- Always filter on `ingestion_date` and, for bronze products, `category`.
- JSON, CSV, or uncompressed scans would be much more expensive; Parquet + Snappy reduces bytes scanned.
- The optional workgroup enforces a 1 GiB per-query scan cutoff. This is a guardrail, not a hard monthly
  budget.
- Avoid `SELECT *` on bronze/silver for routine checks.

### S3

- New Parquet and manifests are small.
- Bronze is per-run and accumulates; silver/gold are canonical snapshots and overwrite the same keys.
- Consider lifecycle rules for old bronze prefixes or raw data after retention requirements are agreed.
- Athena query results are written under `athena-results/`; add a lifecycle rule to expire old results.
- Existing buckets use SSE-S3, so there is no KMS request charge.

### Glue Data Catalog

- No Glue Crawler or ETL job charges.
- Catalog objects and requests are tiny at this scale.
- The database/table count is fixed at 3 databases and 14 tables plus partitions.

### DynamoDB

- On-demand capacity; only a handful of lock operations per run.
- TTL deletes are free.
- The lock table is not a high-traffic workload.

### CloudWatch

- Log retention is 14 days by default.
- EMF metrics are emitted through logs; custom metrics may incur charges at high cardinality.
- Six alarms and one dashboard are within the common free allowances.
- Step Functions logging with `IncludeExecutionData: true` can increase log volume; reduce or disable for
  high-volume production if payload review is not required.

## 6. Cost Guardrails in the Template

- `AthenaWorkGroup` with `BytesScannedCutoffPerQuery: 1073741824` (1 GiB) when enabled.
- `LogRetentionDays` parameter (default 14).
- No provisioned DynamoDB capacity.
- No Glue ETL/Spark/EMR resources.
- No NAT Gateway, VPC, ALB, or always-on compute.
- Parquet + Snappy for all analytical data.
- Partitioned Athena tables to avoid full-prefix scans.
- Optional SNS email alerts rather than a paid paging service.

## 7. Approval Checklist

Before deployment or a large query campaign, confirm:

- [ ] Current `ap-south-1` prices in the AWS Pricing Calculator.
- [ ] Expected number of pipeline runs per month.
- [ ] Expected Athena query volume and bytes scanned.
- [ ] S3 lifecycle/retention policy for raw, bronze, and Athena results.
- [ ] CloudWatch log retention and whether execution data logging is required.
- [ ] Whether the existing `ecommerce-workgroup` already exists (avoid duplicate workgroup cost/conflict).
- [ ] Any organizational budget alarms or cost-allocation tags.

## 8. What Is Not Included

- Existing ingestion compute/network/storage.
- Long-term raw-data storage and archival.
- Internet egress from analysts downloading results.
- AWS Support plan.
- Taxes.
- Data transfer between regions.
- Any future Redshift, EMR, Glue ETL, or streaming resources.
