# =============================================================================
# Athena: query results bucket and workgroup
# =============================================================================

# Athena writes every query's result set to S3
resource "aws_s3_bucket" "athena_results" {
  bucket        = "${local.prefix}-athena-results-${local.suffix}"
  force_destroy = true
}

# Results are only needed briefly; expire them to keep the bucket small
resource "aws_s3_bucket_lifecycle_configuration" "athena_results" {
  bucket = aws_s3_bucket.athena_results.id

  rule {
    id     = "expire-query-results"
    status = "Enabled"
    filter {}

    expiration {
      days = 7
    }
  }
}

# Workgroup = result location + cost guard for every query run in it
resource "aws_athena_workgroup" "drive_pipeline" {
  name          = local.prefix
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1073741824 # 1 GB: cancel runaway queries

    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/results/"
    }
  }
}

output "athena_workgroup" {
  value = aws_athena_workgroup.drive_pipeline.name
}
