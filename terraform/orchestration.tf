# =============================================================================
# Orchestration: new raw file -> EventBridge -> Lambda -> Step Functions
#   Step Functions: run the Glue job (.sync) -> check the row count in Athena
#   Any failure, or zero rows for the date -> SNS email alert
# =============================================================================

# -----------------------------------------------------------------------------
# Alerts
# -----------------------------------------------------------------------------

resource "aws_sns_topic" "alerts" {
  name = "${local.prefix}-alerts"
}

# AWS sends a confirmation email; alerts arrive only after it is confirmed
resource "aws_sns_topic_subscription" "alerts_email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# -----------------------------------------------------------------------------
# Step Functions state machine
# -----------------------------------------------------------------------------

resource "aws_sfn_state_machine" "pipeline" {
  name     = "${local.prefix}-pipeline"
  role_arn = aws_iam_role.sfn.arn

  definition = jsonencode({
    Comment = "Validate one date of raw drive data, then check the result"
    StartAt = "RunGlueJob"
    States = {
      # .sync: Step Functions waits for the Glue run to finish
      RunGlueJob = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = {
          JobName = aws_glue_job.validate_drives.name
          Arguments = {
            "--raw-path.$" = "$.raw_path" # only this date's folder
          }
        }
        ResultPath = "$.glue"
        # The job allows one run at a time: wait and retry instead of failing
        Retry = [{
          ErrorEquals     = ["Glue.ConcurrentRunsExceededException"]
          IntervalSeconds = 60
          MaxAttempts     = 5
          BackoffRate     = 2
        }]
        Catch = [{
          ErrorEquals = ["States.ALL"]
          ResultPath  = "$.error"
          Next        = "NotifyFailure"
        }]
        Next = "CountRows"
      }

      # Data check: the date must have rows in the valid table
      CountRows = {
        Type     = "Task"
        Resource = "arn:aws:states:::athena:startQueryExecution.sync"
        Parameters = {
          "QueryString.$" = "States.Format('SELECT COUNT(*) FROM drives WHERE date = DATE \\'{}\\'', $.date)"
          WorkGroup       = aws_athena_workgroup.drive_pipeline.name
          QueryExecutionContext = {
            Database = aws_glue_catalog_database.drive_pipeline.name
          }
        }
        ResultSelector = {
          "QueryExecutionId.$" = "$.QueryExecution.QueryExecutionId"
        }
        ResultPath = "$.query"
        Catch = [{
          ErrorEquals = ["States.ALL"]
          ResultPath  = "$.error"
          Next        = "NotifyFailure"
        }]
        Next = "GetCount"
      }

      GetCount = {
        Type     = "Task"
        Resource = "arn:aws:states:::athena:getQueryResults"
        Parameters = {
          "QueryExecutionId.$" = "$.query.QueryExecutionId"
        }
        # Row 0 is the header, row 1 holds the count (as a string)
        ResultSelector = {
          "rows.$" = "$.ResultSet.Rows[1].Data[0].VarCharValue"
        }
        ResultPath = "$.count"
        Catch = [{
          ErrorEquals = ["States.ALL"]
          ResultPath  = "$.error"
          Next        = "NotifyFailure"
        }]
        Next = "HasRows"
      }

      HasRows = {
        Type = "Choice"
        Choices = [{
          Variable     = "$.count.rows"
          StringEquals = "0"
          Next         = "NotifyNoRows"
        }]
        Default = "Done"
      }

      NotifyNoRows = {
        Type     = "Task"
        Resource = "arn:aws:states:::sns:publish"
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn
          Subject     = "drive-pipeline: no valid rows"
          "Message.$" = "States.Format('Glue run succeeded but date {} has 0 valid rows (source: {}).', $.date, $.source_key)"
        }
        Next = "Failed"
      }

      NotifyFailure = {
        Type     = "Task"
        Resource = "arn:aws:states:::sns:publish"
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn
          Subject     = "drive-pipeline: run failed"
          "Message.$" = "States.Format('Pipeline failed for date {} (source: {}). Error: {} - {}', $.date, $.source_key, $.error.Error, $.error.Cause)"
        }
        Next = "Failed"
      }

      Failed = { Type = "Fail" }
      Done   = { Type = "Succeed" }
    }
  })
}

# -----------------------------------------------------------------------------
# Trigger: S3 -> EventBridge -> Lambda
# -----------------------------------------------------------------------------

# Send all raw-bucket events to EventBridge (filtering happens in the rule)
resource "aws_s3_bucket_notification" "raw_to_eventbridge" {
  bucket      = aws_s3_bucket.raw.id
  eventbridge = true
}

resource "aws_cloudwatch_event_rule" "raw_file_created" {
  name        = "${local.prefix}-raw-file-created"
  description = "New .jsonl drive file in the raw bucket"

  event_pattern = jsonencode({
    source        = ["aws.s3"]
    "detail-type" = ["Object Created"]
    detail = {
      bucket = { name = [aws_s3_bucket.raw.bucket] }
      object = { key = [{ wildcard = "drives/date=*/*.jsonl" }] }
    }
  })
}

resource "aws_cloudwatch_event_target" "trigger_lambda" {
  rule = aws_cloudwatch_event_rule.raw_file_created.name
  arn  = aws_lambda_function.trigger.arn
}

resource "aws_lambda_permission" "allow_eventbridge" {
  statement_id  = "AllowEventBridgeInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.trigger.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.raw_file_created.arn
}

# Zip the handler; source_code_hash redeploys the function when the code changes
data "archive_file" "trigger" {
  type        = "zip"
  source_dir  = "${path.module}/../lambdas/trigger"
  output_path = "${path.module}/.build/trigger.zip"
}

resource "aws_lambda_function" "trigger" {
  function_name    = "${local.prefix}-trigger"
  role             = aws_iam_role.lambda_trigger.arn
  runtime          = "python3.13"
  handler          = "handler.handler"
  filename         = data.archive_file.trigger.output_path
  source_code_hash = data.archive_file.trigger.output_base64sha256
  timeout          = 30

  # Create the log group first so Terraform (not Lambda) owns its retention
  depends_on = [aws_cloudwatch_log_group.trigger]

  environment {
    variables = {
      STATE_MACHINE_ARN = aws_sfn_state_machine.pipeline.arn
    }
  }
}

resource "aws_cloudwatch_log_group" "trigger" {
  name              = "/aws/lambda/${local.prefix}-trigger"
  retention_in_days = 14
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.pipeline.arn
}
