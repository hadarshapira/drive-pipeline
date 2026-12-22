# drive-pipeline

An event-driven AWS data pipeline for synthetic vehicle drive data: raw JSON
Lines land in S3, a Spark job on AWS Glue validates, quarantines and
deduplicates them into partitioned Parquet, and Athena queries the result.
Everything is defined in Terraform.

## Architecture

```mermaid
flowchart LR
    U[generator<br/>JSON Lines] -->|upload| RAW[(S3 raw<br/>drives/date=YYYY-MM-DD/)]
    RAW -->|Object Created| EB[EventBridge rule<br/>*.jsonl under drives/]
    EB --> L[Lambda trigger<br/>date from key]
    L -->|StartExecution| SF{{Step Functions}}
    SF -->|startJobRun.sync| G[Glue 5.0 Spark job<br/>validate + dedup]
    G --> P[(S3 processed<br/>drives/ Parquet)]
    G --> Q[(S3 processed<br/>quarantine/ Parquet)]
    P & Q --- C[Glue Data Catalog<br/>partition projection]
    SF -->|COUNT rows for date| A[Athena workgroup]
    A --- C
    SF -->|failure / 0 rows| SNS[SNS topic → email]
    CW[CloudWatch alarms<br/>Lambda errors, failed runs] --> SNS
```

**Flow for one new file**

1. A file is uploaded to `s3://<raw>/drives/date=2026-12-17/drives_001.jsonl`.
2. S3 sends the event to EventBridge; the rule matches `drives/date=*/*.jsonl`.
3. The Lambda reads the date from the key and starts a Step Functions
   execution with `raw_path = .../drives/date=2026-12-17/`.
4. Step Functions runs the Glue job and waits for it (`.sync`). If another
   run is in progress it retries with backoff.
5. The job reprocesses only that date. Dynamic partition overwrite replaces
   that date's folder and leaves the others untouched, so re-runs are idempotent.
6. Step Functions counts the date's rows in Athena; zero rows or any failure
   sends an SNS email.

## Data and data quality

The generator (`generator/generate_drives.py`) writes one record per camera
frame, with deliberate problems at known rates, so every run can be checked
against ground truth.

| Problem | How it is caught | Goes to |
|---|---|---|
| Truncated line (invalid JSON) | `PERMISSIVE` read → `_corrupt_record` | quarantine `malformed_json` |
| Missing required field | null check on all fields | quarantine `missing_field` |
| Wrong type (`"fast"` as speed) | `try_cast` returns null | quarantine `wrong_type` |
| Bad timestamp | `try_to_timestamp` returns null | quarantine `bad_timestamp` |
| Unknown camera | not in the allowed set | quarantine `unknown_camera` |
| Out of range (lat/lon/speed/frame) | range rules | quarantine `out_of_range` |
| Exact duplicate | `dropDuplicates(event_id)` | dropped |

Every row is read as text first, so a bad value never nulls out a whole row and
the quarantine keeps the original text plus the reason and time it was rejected.

Results for `--seed 42 --date 2026-12-16`: 4893 lines → 4743 valid + 150
quarantined → 4650 after removing 93 duplicates. The Parquet output is 175 KB
against 1.16 MB of JSON.

## Repository

| Path | What it is |
|---|---|
| `generator/generate_drives.py` | synthetic data with injected errors and duplicates |
| `jobs/validate_drives.py` | the Spark job (same code runs locally and on Glue) |
| `lambdas/trigger/handler.py` | EventBridge → Step Functions trigger |
| `terraform/main.tf` | provider, buckets (raw, processed, scripts) |
| `terraform/iam.tf` | least-privilege roles for Glue, Step Functions and Lambda |
| `terraform/glue.tf` | job script upload and the Glue job |
| `terraform/catalog.tf` | catalog database and the `drives` / `quarantine` tables |
| `terraform/athena.tf` | query results bucket and workgroup (1 GB scan limit) |
| `terraform/orchestration.tf` | SNS, state machine, EventBridge rule, Lambda |
| `terraform/monitoring.tf` | CloudWatch alarms |
| `sql/checks.sql`, `scripts/athena_query.ps1` | data checks run in Athena |
| `docker-compose.yml` | local Spark on the official AWS Glue 5 image |

## Running it

Prerequisites: Terraform ≥ 1.15, AWS CLI v2 signed in (`aws login --profile
drive-pipeline`), Docker, Python 3.

```powershell
# Local development: the same job on the Glue 5 image (Spark 3.5, Python 3.11)
python generator/generate_drives.py --date 2026-12-16 --seed 42
docker compose run --rm glue spark-submit jobs/validate_drives.py

# Deploy (alert_email goes in terraform/terraform.tfvars, which is gitignored)
terraform -chdir=terraform init
terraform -chdir=terraform apply

# Trigger the pipeline: upload a file
aws s3 cp data/raw/date=2026-12-17/drives_001.jsonl `
  s3://drive-pipeline-raw-<account>/drives/date=2026-12-17/drives_001.jsonl --profile drive-pipeline

# Check the data in Athena
.\scripts\athena_query.ps1 sql\checks.sql
```

## Design decisions

- **Glue over EMR**: serverless, billed per second (1-minute minimum), no
  cluster to manage; right for a small daily batch.
- **Tables in Terraform, not a crawler**: the schema is a contract, reviewed in
  code; a crawler can guess types wrong and costs money per run.
- **Partition projection**: Athena computes partitions from a template, so new
  dates are queryable immediately without `MSCK REPAIR TABLE`.
- **Quarantine instead of dropping**: bad rows are kept with a reason, so they
  can be counted, alerted on and reprocessed.
- **Data check after the job**: a `SUCCEEDED` Glue run with zero valid rows is
  still a failure.

## Cost and teardown

A run costs about 2–3 cents (2 × G.1X workers, about 1 minute). Athena queries
here scan kilobytes. An AWS Budget alerts at 10 USD a month.

```powershell
terraform -chdir=terraform destroy
```

`force_destroy` on the buckets lets `destroy` remove them with their data.
Acceptable for a sandbox, never for production data.

## Next steps

- Cross-batch dedup: anti-join new `event_id`s against recent partitions, or
  move the table to Apache Iceberg and use `MERGE INTO`.
- Glue Data Quality rules and published row-count metrics.
- CI: `terraform fmt -check`, `validate`, `plan` on every pull request, and
  remote state in S3 with locking.
