# =============================================================================
# Monitoring: alarms on the parts that can fail outside the state machine
# The state machine alerts on its own failures (Catch -> SNS); these alarms
# cover the rest, e.g. the trigger Lambda crashing so no run ever starts.
# =============================================================================

# Trigger Lambda errors: a new file arrived but no pipeline run was started
resource "aws_cloudwatch_metric_alarm" "trigger_errors" {
  alarm_name          = "${local.prefix}-trigger-errors"
  alarm_description   = "The trigger Lambda failed: a raw file may not have been processed"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.trigger.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching" # no invocations = nothing wrong
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

# Executions that failed or timed out, including ones the Catch could not handle
resource "aws_cloudwatch_metric_alarm" "pipeline_failed" {
  alarm_name          = "${local.prefix}-pipeline-failed"
  alarm_description   = "A pipeline execution failed, timed out or was aborted"
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = aws_sfn_state_machine.pipeline.arn }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

# CloudWatch alarms publish to SNS with the topic's resource policy
data "aws_iam_policy_document" "alerts_topic" {
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.suffix]
    }
  }
}

resource "aws_sns_topic_policy" "alerts" {
  arn    = aws_sns_topic.alerts.arn
  policy = data.aws_iam_policy_document.alerts_topic.json
}
