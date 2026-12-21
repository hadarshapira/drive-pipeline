# =============================================================================
# IAM role assumed by the Glue job
#
# Least privilege: the role can read raw input and the job script, and write
# only to the processed bucket. Glue's own needs (CloudWatch logs, metrics,
# Data Catalog) come from the AWS managed policy AWSGlueServiceRole.
# =============================================================================

# -----------------------------------------------------------------------------
# Trust policy: only the Glue service may assume this role
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue_job" {
  name               = "${local.prefix}-glue-job"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

# -----------------------------------------------------------------------------
# Permissions
# -----------------------------------------------------------------------------

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_job.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# S3 access for the job.
# Bucket-level actions (ListBucket) apply to the bucket ARN; object-level
# actions (Get/Put/DeleteObject) apply to "<bucket ARN>/*".
data "aws_iam_policy_document" "glue_s3" {
  # Spark lists prefixes to discover input files and date= partitions.
  # Not granted on scripts: Glue fetches the script by its exact key.
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.raw.arn, aws_s3_bucket.processed.arn]
  }

  statement {
    actions = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.raw.arn}/*",
      "${aws_s3_bucket.processed.arn}/*",
      "${aws_s3_bucket.scripts.arn}/*",
    ]
  }

  # Delete is required for overwrite mode and for Spark's commit protocol,
  # which writes to a staging prefix and then copies + deletes.
  statement {
    actions   = ["s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.processed.arn}/*"]
  }
}

resource "aws_iam_role_policy" "glue_s3" {
  name   = "${local.prefix}-glue-s3"
  role   = aws_iam_role.glue_job.id
  policy = data.aws_iam_policy_document.glue_s3.json
}

# -----------------------------------------------------------------------------
# Outputs
# -----------------------------------------------------------------------------

output "glue_role_arn" {
  value = aws_iam_role.glue_job.arn
}
