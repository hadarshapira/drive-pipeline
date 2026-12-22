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

# -----------------------------------------------------------------------------
# Step Functions role: run the Glue job, query Athena, publish alerts
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "sfn_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "sfn" {
  name               = "${local.prefix}-sfn"
  assume_role_policy = data.aws_iam_policy_document.sfn_assume.json
}

data "aws_iam_policy_document" "sfn" {
  # glue:startJobRun.sync polls the run until it finishes
  statement {
    actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
    resources = [aws_glue_job.validate_drives.arn]
  }

  statement {
    actions   = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:StopQueryExecution"]
    resources = [aws_athena_workgroup.drive_pipeline.arn]
  }

  # Athena reads table metadata with the caller's permissions
  statement {
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"]
    resources = [
      "arn:aws:glue:${local.region}:${local.suffix}:catalog",
      aws_glue_catalog_database.drive_pipeline.arn,
      "arn:aws:glue:${local.region}:${local.suffix}:table/${aws_glue_catalog_database.drive_pipeline.name}/*",
    ]
  }

  # ...and the data files, and writes the result set to the results bucket
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.processed.arn, aws_s3_bucket.athena_results.arn]
  }
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.processed.arn}/*"]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.athena_results.arn}/*"]
  }

  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }
}

resource "aws_iam_role_policy" "sfn" {
  name   = "${local.prefix}-sfn"
  role   = aws_iam_role.sfn.id
  policy = data.aws_iam_policy_document.sfn.json
}

# -----------------------------------------------------------------------------
# Trigger Lambda role: write its logs, start the state machine
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda_trigger" {
  name               = "${local.prefix}-trigger-lambda"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

resource "aws_iam_role_policy_attachment" "lambda_logs" {
  role       = aws_iam_role.lambda_trigger.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

data "aws_iam_policy_document" "lambda_trigger" {
  statement {
    actions   = ["states:StartExecution"]
    resources = [aws_sfn_state_machine.pipeline.arn]
  }
}

resource "aws_iam_role_policy" "lambda_trigger" {
  name   = "${local.prefix}-trigger-lambda"
  role   = aws_iam_role.lambda_trigger.id
  policy = data.aws_iam_policy_document.lambda_trigger.json
}
