# drive-pipeline

[![CI](https://github.com/hadarshapira/drive-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/hadarshapira/drive-pipeline/actions/workflows/ci.yml)

An event-driven data pipeline on AWS for synthetic vehicle drive data. Raw JSON
Lines land in S3. A Spark job on AWS Glue validates every row, quarantines bad
ones with a reason, removes duplicates and writes date-partitioned Parquet that
Athena queries. Step Functions orchestrates each run, and every resource is
defined in Terraform.

The data generator injects known errors and duplicates at fixed rates, so every
stage can be checked against an exact ground truth.

**Stack:** Python · PySpark 3.5 (AWS Glue 5.0) · Terraform · S3 · EventBridge ·
Lambda · Step Functions · Glue Data Catalog · Athena · SNS · CloudWatch · Docker

---

## Contents

- [Architecture](#architecture)
- [Data and data quality](#data-and-data-quality)
- [Repository layout](#repository-layout)
- [Prerequisites](#prerequisites)
- [Part A: run locally (no AWS account needed)](#part-a-run-locally-no-aws-account-needed)
- [Part B: deploy and run on AWS](#part-b-deploy-and-run-on-aws)
- [Tear down](#tear-down)
- [Troubleshooting](#troubleshooting)
- [Design decisions](#design-decisions)
- [Limitations and next steps](#limitations-and-next-steps)

---

## Architecture

```mermaid
flowchart LR
    U[generator<br/>JSON Lines] -->|upload| RAW[(S3 raw<br/>drives/date=YYYY-MM-DD/)]
    RAW -->|Object Created| EB[EventBridge rule<br/>drives/date=*/*.jsonl]
    EB --> L[Lambda trigger<br/>date from key]
    L -->|StartExecution| SF{{Step Functions}}
    SF -->|startJobRun.sync| G[Glue 5.0 Spark job<br/>validate · quarantine · dedup]
    G --> P[(S3 processed<br/>drives/ Parquet)]
    G --> Q[(S3 processed<br/>quarantine/drives/ Parquet)]
    P & Q --- C[Glue Data Catalog<br/>partition projection]
    SF -->|COUNT rows for the date| A[Athena workgroup]
    A --- C
    SF -->|failure or 0 rows| SNS[SNS topic → email]
    CW[CloudWatch alarms<br/>Lambda errors · failed executions] --> SNS
```

**What happens when a file is uploaded**

1. A file lands at `s3://<raw-bucket>/drives/date=2026-12-17/drives_001.jsonl`.
2. S3 sends an *Object Created* event to EventBridge. The rule matches only
   `.jsonl` files under `drives/date=*/`.
3. The Lambda reads the date from the object key and starts a Step Functions
   execution for that date's folder only.
4. Step Functions runs the Glue job and waits for it to finish (`.sync`). If a
   run is already in progress, it retries with backoff.
5. The job processes that one date. Dynamic partition overwrite replaces only
   that date's output folder, so re-running a date is safe (idempotent).
6. Step Functions counts the date's rows in Athena. Any failure, or zero valid
   rows, publishes an email alert through SNS.

---

## Data and data quality

Each record is one camera frame (4 cameras × 1 frame per second per drive):

```json
{"event_id": "01a28055-36f0-7e46-...", "session_id": "S-000001", "vehicle_id": "V-004",
 "camera_id": "front", "frame_number": 0, "event_ts": "2026-12-16T19:29:58.000Z",
 "lat": 32.085285, "lon": 34.781888, "speed_kmh": 30.3}
```

About 3% of records are corrupted on purpose and about 2% of clean records are
duplicated. The job reads **every field as text first**, so one bad value never
nulls out a whole row, then tests each row against the rules in order. The first
rule a row breaks becomes its `reject_reason`.

| Injected problem | How the job detects it | Result |
|---|---|---|
| Truncated line (invalid JSON) | `PERMISSIVE` read puts it in `_corrupt_record` | quarantine: `malformed_json` |
| Missing field (`null`) | null check on every field | quarantine: `missing_field` |
| Wrong type (`"speed_kmh": "fast"`) | `try_cast` returns null | quarantine: `wrong_type` |
| Bad timestamp (`16/12/2026 19:29:58`) | `try_to_timestamp` returns null | quarantine: `bad_timestamp` |
| Unknown camera (`roof`) | not in the allowed set | quarantine: `unknown_camera` |
| Out of range (speed, lat, lon) | range rules | quarantine: `out_of_range` |
| Exact duplicate | `dropDuplicates(event_id)` | removed |

Quarantined rows keep their original text, the reason and the time they were
rejected, so they can be counted, investigated and reprocessed.

**Ground truth** (`--seed 42 --date 2026-12-16`, the defaults used below):

| | Rows |
|---|---|
| Lines in the file | 4893 |
| Quarantined | 150 (missing_field 32, malformed_json 29, wrong_type 24, bad_timestamp 24, out_of_range 21, unknown_camera 20) |
| Valid before dedup | 4743 |
| Duplicates removed | 93 |
| **Valid rows written** | **4650** |

The Parquet output is about 175 KB, against 1.16 MB of JSON.

---

## Repository layout

| Path | Purpose |
|---|---|
| `generator/generate_drives.py` | Synthetic data with injected errors and duplicates (standard library only) |
| `jobs/validate_drives.py` | The Spark job. The same file runs locally and on Glue |
| `jobs/smoke_test.py` | Checks the local Spark environment |
| `lambdas/trigger/handler.py` | EventBridge → Step Functions trigger |
| `terraform/main.tf` | Provider, shared values, S3 buckets |
| `terraform/variables.tf` | Inputs: alert email, region, profile |
| `terraform/iam.tf` | Least-privilege roles for Glue, Step Functions and Lambda |
| `terraform/glue.tf` | Uploads the job script and defines the Glue job |
| `terraform/catalog.tf` | Catalog database and the `drives` / `quarantine` tables |
| `terraform/athena.tf` | Query-results bucket and workgroup (1 GB scan limit per query) |
| `terraform/orchestration.tf` | SNS topic, state machine, EventBridge rule, Lambda |
| `terraform/monitoring.tf` | CloudWatch alarms |
| `sql/checks.sql` | Data checks to run in Athena |
| `scripts/athena_query.py` | Runs a `.sql` file in Athena and prints the results |
| `tests/test_generator.py` | Generator tests (reproducibility, ground truth) |
| `docker-compose.yml` | Local Spark on the official AWS Glue 5 image |

---

## Prerequisites

| Tool | Version | Needed for | Check |
|---|---|---|---|
| Git | any | cloning | `git --version` |
| Python | 3.10+ | generator, tests, Athena script | `python --version` |
| Docker (Desktop or Engine) with Compose v2 | recent | local Spark (Part A) | `docker compose version` |
| AWS CLI | v2 (2.32+ for `aws login`) | Part B | `aws --version` |
| Terraform | 1.15+ | Part B | `terraform version` |
| AWS account | | Part B | |

Notes:

- **Shells.** Commands below work in bash/zsh (Linux, macOS, Git Bash) and in
  PowerShell unless marked otherwise. Run all of them from the repository root.
  On some systems Python is `python3` instead of `python`.
- **Windows:** use Docker for Spark. Running PySpark natively on Windows fails
  when writing Parquet unless Hadoop's `winutils.exe` is installed.
- **Apple Silicon:** if the Glue image has no `arm64` build for your version,
  Docker runs it under emulation. It works, but it is slower.
- **Disk:** the Glue image is about 5 GB.

---

## Part A: run locally (no AWS account needed)

### A1. Clone

```bash
git clone https://github.com/hadarshapira/drive-pipeline.git
cd drive-pipeline
```

### A2. Generate data and run the tests

```bash
python generator/generate_drives.py --seed 42 --date 2026-12-16
python -m unittest discover -s tests -v
```

The generator writes `data/raw/date=2026-12-16/drives_001.jsonl` and prints a
summary. It should match the ground-truth table above (4893 lines, 4650 clean,
93 duplicates). Without `--seed`, the run uses a random seed and prints it.

### A3. Pull the Spark image and run the smoke test

```bash
docker compose pull
docker compose run --rm glue spark-submit jobs/smoke_test.py
```

Expected: the output ends with `count: 5` and `read back: 5`.

### A4. Run the job

```bash
docker compose run --rm glue spark-submit jobs/validate_drives.py
```

With no arguments the job uses local paths. It reads `data/raw/` and writes:

```text
data/processed/drives/date=2026-12-16/part-...snappy.parquet     (valid rows)
data/quarantine/drives/date=2026-12-16/part-...snappy.parquet    (rejected rows)
```

The log prints each step. Check these lines against the ground truth:

```text
total: 4893
valid: 4743 | quarantine: 150
 before: 4743 | after: 4650 | dropped: 93
Deduped read from parquet: 4650
```

Re-running is safe: only the dates present in the input are overwritten.
To start from scratch, delete the `data/` folder.

---

## Part B: deploy and run on AWS

> **Cost:** a full run costs a few cents (one Glue run is about 2 × G.1X
> workers for about a minute, roughly 0.02–0.03 USD). Everything else here is
> within free tiers or near zero. Create a budget alert in the AWS Billing
> console before you start, and [tear everything down](#tear-down) when you are
> done.

### B1. Sign in with the AWS CLI

Any credential method works. Pick one:

```bash
aws login --profile drive-pipeline           # browser sign-in (CLI 2.32+)
aws configure sso --profile drive-pipeline   # IAM Identity Center
aws configure --profile drive-pipeline       # access keys (least preferred)
```

Check which account you are using:

```bash
aws sts get-caller-identity --profile drive-pipeline
```

Use an identity that can create IAM roles, S3, Glue, Lambda, Step Functions,
EventBridge, SNS, Athena and CloudWatch resources, for example an administrator
in a sandbox account.

### B2. Configure Terraform

```bash
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
```

On PowerShell use `Copy-Item` in place of `cp`. Then edit
`terraform/terraform.tfvars`:

```hcl
alert_email = "you@example.com"
aws_profile = "drive-pipeline"   # the profile from B1; omit to use the default chain
aws_region  = "eu-north-1"       # optional; any region with Glue 5.0 and Athena
```

`terraform.tfvars` is gitignored, so your email never reaches the repository.

### B3. Create the infrastructure

```bash
terraform -chdir=terraform init
terraform -chdir=terraform plan
terraform -chdir=terraform apply
```

Review the plan, then type `yes`. The apply creates about 30 resources in a few
minutes. The longest one is the S3 lifecycle rule, at about one minute.

Bucket names end with your account ID, so they are globally unique. Print them
with `terraform -chdir=terraform output`.

### B4. Confirm the alert subscription

AWS emails a message titled **"AWS Notification - Subscription Confirmation"**
to `alert_email`. Open it and click **Confirm subscription**. Until you do,
alerts are not delivered. The rest of the pipeline works without it.

### B5. Upload data, which triggers the pipeline

```bash
python generator/generate_drives.py --seed 42 --date 2026-12-16
aws s3 cp data/raw/date=2026-12-16/drives_001.jsonl "s3://$(terraform -chdir=terraform output -raw raw_bucket_name)/drives/date=2026-12-16/drives_001.jsonl" --profile drive-pipeline
```

Keep the `date=YYYY-MM-DD/` part of the key. The trigger only reacts to
`drives/date=*/*.jsonl`.

### B6. Watch it run

The whole run takes about 3 minutes, mostly Glue startup.

```bash
# Step Functions executions (RUNNING -> SUCCEEDED)
aws stepfunctions list-executions --state-machine-arn "$(terraform -chdir=terraform output -raw state_machine_arn)" --max-items 5 --profile drive-pipeline

# Glue job runs
aws glue get-job-runs --job-name drive-pipeline-validate-drives --max-items 3 --profile drive-pipeline
```

In the console:

- **Step Functions:** open `drive-pipeline-pipeline` for a graph of every step.
- **Glue → ETL jobs:** open `drive-pipeline-validate-drives`, then **Runs** for
  links to the logs.
- **CloudWatch Logs:** `/aws-glue/jobs/output` holds the job's own output.
  `/aws-glue/jobs/error` holds Spark's log, which includes INFO lines despite
  its name. The Lambda logs to `/aws/lambda/drive-pipeline-trigger`.

### B7. Check the data in Athena

```bash
python scripts/athena_query.py sql/checks.sql --profile drive-pipeline
```

Add `--region <region>` if your profile's default region differs from
`aws_region`. Expected for 2026-12-16: `valid_rows` 4650, distinct `event_id`
4650, and the quarantine reasons from the ground-truth table.

To use the Athena console instead, pick the **drive-pipeline** workgroup, which
has the result location set up, and the **drive_pipeline** database:

```sql
SELECT date, COUNT(*) FROM drives GROUP BY date;
```

### B8. Try more

- **Incremental run.** Generate and upload another day, for example
  `--seed 7 --date 2026-12-17`. Only that date is processed. 2026-12-16 keeps
  its 4650 rows, and 2026-12-17 gets 4653.
- **Idempotency.** Upload the same file again. The date is rewritten with the
  same result, not doubled.
- **Run the job by hand.** `aws glue start-job-run --job-name drive-pipeline-validate-drives`
  processes every date under `drives/`.

After you change `jobs/validate_drives.py` or the Lambda code, run
`terraform -chdir=terraform apply` again. Terraform detects the change by file
hash and re-uploads the code.

---

## Tear down

```bash
terraform -chdir=terraform destroy
```

This removes every resource, including the buckets and their data
(`force_destroy` is enabled, which is acceptable for a sandbox but never for
production data). Two things outside Terraform may remain, and you can delete
them in the CloudWatch console:

- **Glue log groups:** `/aws-glue/jobs/output` and `/aws-glue/jobs/error`.
  Glue creates them itself.
- **The Glue job's temporary bucket:** `aws-glue-assets-<account>-<region>`,
  if Glue created one.

---

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `ExpiredToken`, `The security token included in the request is expired` | Session credentials expired. Run `aws login --profile drive-pipeline` (or `aws sso login`) again. |
| Terraform: `Inconsistent dependency lock file` or provider not installed | Run `terraform -chdir=terraform init` again, for example after pulling changes that add a provider. |
| Terraform asks for `var.alert_email` | `terraform/terraform.tfvars` is missing. See B2. |
| `No valid credential sources found` | No profile and no default credentials. Set `aws_profile` in `terraform.tfvars`, or set `AWS_PROFILE` (`export AWS_PROFILE=...` / `$env:AWS_PROFILE="..."`). |
| Docker: `permission denied` writing `data/` (Linux) | The container user's UID differs from yours. Run `sudo chown -R $(id -u):$(id -g) data`, or create `data/` with open permissions first (`mkdir -m 777 data`). |
| Native PySpark on Windows fails writing Parquet (`winutils`, `HADOOP_HOME`) | Use the Docker setup in Part A. |
| Uploaded a file but no execution started | The key must match `drives/date=YYYY-MM-DD/<name>.jsonl`. Check `/aws/lambda/drive-pipeline-trigger` for `skipped` lines. |
| Execution `FAILED` | Open it in the Step Functions console. The failed step shows the error. Glue errors are in `/aws-glue/jobs/error`. You also get an email if the subscription is confirmed. |
| Athena returns 0 rows | Check four things: the query runs in the right region; the workgroup is `drive-pipeline`; the data's date falls in the projection range (`2020-01-01` to today, in `catalog.tf`); the Glue run actually succeeded. |
| Athena: `output location not specified` | Select the **drive-pipeline** workgroup, not `primary`. |
| No alert emails | The SNS subscription was not confirmed (B4). Also check your spam folder. |
| Git Bash mangles `/aws-glue/...` in `aws logs` commands | Prefix the command with `MSYS_NO_PATHCONV=1`. |

---

## Design decisions

- **Every field read as text, then `try_cast`.** A typed read nulls the whole
  row on one bad value and hides which field was wrong.
- **Quarantine instead of dropping.** Rejected rows stay queryable, with a
  reason, for alerting and reprocessing.
- **The same job locally and in Glue.** The official Glue 5 image gives the
  same Spark, Python and Java versions. Paths are arguments, and
  `parse_known_args` ignores the arguments Glue adds itself.
- **Incremental and idempotent.** Each upload processes only its date
  (`basePath` keeps the `date` column). Dynamic partition overwrite makes
  re-runs safe.
- **Glue over EMR.** Serverless, billed per second, no cluster to run; it suits
  small daily batches.
- **Tables in Terraform, not a crawler.** The schema is a reviewed contract. A
  crawler can infer wrong types, and every crawl costs money.
- **Partition projection.** Athena derives partitions from a template, so new
  dates are queryable at once with no `MSCK REPAIR TABLE`. Only Athena
  understands projection, which is fine here because Spark reads S3 paths
  directly.
- **A data check after the job.** A `SUCCEEDED` Glue run that wrote zero valid
  rows is still a failure. Step Functions catches it with an Athena count.
- **Least privilege.** Each component has its own IAM role, limited to the
  resources it uses.

---

## Limitations and next steps

- Duplicates are removed within a run, not against data already written. Next
  step: an anti-join on `event_id` against recent partitions, or Apache Iceberg
  with `MERGE INTO`.
- Terraform state is local. For a team, use an S3 backend with state locking
  and run `plan` in CI on every pull request.
- Data-quality thresholds, such as the quarantine rate, could be published as
  CloudWatch metrics or defined as Glue Data Quality rules.
- Unit tests for the Spark validation rules (pytest with a local SparkSession).
