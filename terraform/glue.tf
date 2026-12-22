# =============================================================================
# Glue: the validate/dedup Spark job and its script in S3
# =============================================================================

# Glue runs scripts from S3, so the job script is uploaded as part of the
# configuration. etag (file MD5) makes Terraform re-upload it on every change.
resource "aws_s3_object" "validate_script" {
  bucket = aws_s3_bucket.scripts.id
  key    = "jobs/validate_drives.py"
  source = local.validate_script_path
  etag   = filemd5(local.validate_script_path)
}

# Spark ETL job: raw JSON Lines -> valid Parquet + quarantine Parquet.
# Glue 5.0 matches the local Docker image (Spark 3.5, Python 3.11).
resource "aws_glue_job" "validate_drives" {
  name         = "${local.prefix}-validate-drives"
  role_arn     = aws_iam_role.glue_job.arn
  glue_version = "5.0"

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/${aws_s3_object.validate_script.key}"
    python_version  = "3"
  }

  # Smallest allowed cluster (2 x 1 DPU); timeout caps the cost of a stuck run
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15 # minutes

  # Passed to the script's argparse; can be overridden per run (--arguments)
  default_arguments = {
    "--raw-path"        = "s3://${aws_s3_bucket.raw.bucket}/drives/"
    "--raw-base-path"   = "s3://${aws_s3_bucket.raw.bucket}/drives/"
    "--valid-path"      = "s3://${aws_s3_bucket.processed.bucket}/drives/"
    "--quarantine-path" = "s3://${aws_s3_bucket.processed.bucket}/quarantine/drives/"
  }
}
