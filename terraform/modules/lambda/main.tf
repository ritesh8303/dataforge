data "archive_file" "lambda_zip" {
  type        = "zip"
  source_dir  = var.source_dir
  output_path = "${path.module}/${var.function_name}.zip"
}

# SQS DLQ — created for all Lambdas, wired automatically
resource "aws_sqs_queue" "lambda_dlq" {
  name                      = "${var.function_name}-dlq"
  message_retention_seconds = 1209600 # 14 days
}

resource "aws_iam_role_policy" "lambda_dlq_policy" {
  name = "${var.function_name}-dlq-policy"
  role = var.lambda_role_name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["sqs:SendMessage"]
      Resource = aws_sqs_queue.lambda_dlq.arn
    }]
  })
}

resource "aws_lambda_function" "this" {
  filename                       = data.archive_file.lambda_zip.output_path
  function_name                  = var.function_name
  role                           = var.lambda_role_arn
  handler                        = var.handler
  runtime                        = "python3.11"
  source_code_hash               = data.archive_file.lambda_zip.output_base64sha256
  timeout                        = var.timeout
  memory_size                    = var.memory_size
  layers                         = var.layers
  reserved_concurrent_executions = var.reserved_concurrent_executions >= 0 ? var.reserved_concurrent_executions : null

  dead_letter_config {
    target_arn = aws_sqs_queue.lambda_dlq.arn
  }

  environment {
    variables = merge(
      var.env_vars,
      var.enable_alerts ? { SNS_TOPIC_ARN = aws_sns_topic.alerts[0].arn } : {}
    )
  }

  # Code is deployed by scripts/deploy_lambdas.py, which bundles the pip
  # dependencies (pydantic etc.) that are gitignored under src/. Terraform's
  # src-only zip lacks them, so letting Terraform push code breaks the Match API.
  # Terraform creates the function once and then manages configuration only.
  lifecycle {
    ignore_changes = [filename, source_code_hash]
  }
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/aws/lambda/${var.function_name}"
  retention_in_days = 3
}

# CloudWatch alarm — triggers SNS when Lambda errors > 0
resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  count               = var.enable_alerts ? 1 : 0
  alarm_name          = "${var.function_name}-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Lambda ${var.function_name} has errors"
  alarm_actions       = [aws_sns_topic.alerts[0].arn]

  dimensions = {
    FunctionName = aws_lambda_function.this.function_name
  }
}

# SNS topic + email subscription for alerts
resource "aws_sns_topic" "alerts" {
  count = var.enable_alerts ? 1 : 0
  name  = "${var.function_name}-alerts"
}

resource "aws_sns_topic_subscription" "email_alert" {
  count     = var.enable_alerts ? 1 : 0
  topic_arn = aws_sns_topic.alerts[0].arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# Allow S3 to invoke this Lambda
resource "aws_lambda_permission" "allow_s3" {
  statement_id  = "AllowS3Invoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.this.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = var.bronze_bucket_arn
}

locals {
  schedule_configs = var.enable_schedule ? concat(
    [{
      key        = "primary"
      expression = var.schedule_expression
    }],
    [
      for rule in var.extra_schedule_rules : {
        key        = rule.name_suffix
        expression = rule.expression
      }
    ]
  ) : []
}

resource "aws_cloudwatch_event_rule" "daily_trigger" {
  for_each = { for cfg in local.schedule_configs : cfg.key => cfg }

  name                = "${var.function_name}-schedule-${each.key}"
  description         = "Triggers ${var.function_name} (${each.key})"
  schedule_expression = each.value.expression
}

resource "aws_cloudwatch_event_target" "lambda_target" {
  for_each = aws_cloudwatch_event_rule.daily_trigger

  rule      = each.value.name
  target_id = "SendToLambda-${each.key}"
  arn       = aws_lambda_function.this.arn
}

resource "aws_lambda_permission" "allow_eventbridge" {
  for_each = aws_cloudwatch_event_rule.daily_trigger

  statement_id  = "AllowExecutionFromEventBridge-${each.key}"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.this.function_name
  principal     = "events.amazonaws.com"
  source_arn    = each.value.arn
}
