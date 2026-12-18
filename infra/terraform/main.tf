resource "random_id" "suffix" {
  byte_length = 3
}

locals {
  lake_bucket_name = "${var.project_name}-${var.environment}-${random_id.suffix.hex}"
  glue_job_name    = "${var.project_name}-transform-${var.environment}"
  athena_workgroup = "${var.project_name}-${var.environment}"
  glue_script_key  = "scripts/glue_transform_weather.py"
}

resource "aws_s3_bucket" "lake" {
  bucket        = local.lake_bucket_name
  force_destroy = false
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "expire-old-raw"
    status = "Enabled"
    filter { prefix = "raw/" }
    expiration { days = var.raw_expiration_days }
    noncurrent_version_expiration { noncurrent_days = 30 }
  }

  rule {
    id     = "expire-quarantine"
    status = "Enabled"
    filter { prefix = "quarantine/" }
    expiration { days = var.quarantine_expiration_days }
    noncurrent_version_expiration { noncurrent_days = 14 }
  }

  rule {
    id     = "expire-temporary-query-and-job-files"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 30 }
  }

  rule {
    id     = "expire-glue-temp-files"
    status = "Enabled"
    filter { prefix = "glue-temp/" }
    expiration { days = 7 }
  }

  rule {
    id     = "expire-spark-ui-logs"
    status = "Enabled"
    filter { prefix = "spark-ui-logs/" }
    expiration { days = 14 }
  }

  rule {
    id     = "expire-dbt-temp-files"
    status = "Enabled"
    filter { prefix = "dbt-tmp/" }
    expiration { days = 7 }
  }

  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 7 }
  }
}

resource "aws_s3_object" "glue_script" {
  bucket                 = aws_s3_bucket.lake.id
  key                    = local.glue_script_key
  source                 = "${path.module}/../../spark/jobs/glue_transform_weather.py"
  source_hash            = filemd5("${path.module}/../../spark/jobs/glue_transform_weather.py")
  server_side_encryption = "AES256"
  content_type           = "text/x-python"
}

resource "aws_glue_catalog_database" "lake" {
  name        = var.glue_database_name
  description = "NOAA GHCN-D weather lakehouse database"
}

resource "aws_athena_workgroup" "lake" {
  name          = local.athena_workgroup
  description   = "Cost-controlled Athena workgroup for the NOAA weather lakehouse"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
  }
}

resource "aws_iam_role" "glue" {
  name = "${var.project_name}-glue-role-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_lake_access" {
  name = "${var.project_name}-lake-access"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "LakeBucketList"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = [aws_s3_bucket.lake.arn]
      },
      {
        Sid      = "LakeObjectReadWrite"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = ["${aws_s3_bucket.lake.arn}/*"]
      },
      {
        Sid    = "GlueCatalog"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase", "glue:GetDatabases", "glue:CreateTable", "glue:GetTable",
          "glue:GetTables", "glue:UpdateTable", "glue:DeleteTable", "glue:GetTableVersion",
          "glue:GetTableVersions", "glue:GetPartition", "glue:GetPartitions",
          "glue:CreatePartition", "glue:BatchCreatePartition", "glue:BatchGetPartition",
          "glue:BatchDeletePartition"
        ]
        Resource = [
          "arn:aws:glue:${var.aws_region}:*:catalog",
          "arn:aws:glue:${var.aws_region}:*:database/${var.glue_database_name}",
          "arn:aws:glue:${var.aws_region}:*:table/${var.glue_database_name}/*"
        ]
      },
      {
        Sid       = "PublishCustomMetrics"
        Effect    = "Allow"
        Action    = ["cloudwatch:PutMetricData"]
        Resource  = "*"
        Condition = { StringEquals = { "cloudwatch:namespace" = "WeatherLakehouse" } }
      }
    ]
  })
}

resource "aws_glue_job" "transform" {
  name              = local.glue_job_name
  role_arn          = aws_iam_role.glue.arn
  glue_version      = var.glue_version
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  max_retries       = 1
  timeout           = 30
  execution_property { max_concurrent_runs = 1 }

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake.bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--datalake-formats"                 = "iceberg"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.lake.bucket}/spark-ui-logs/"
    "--GLUE_DATABASE"                    = var.glue_database_name
    "--TARGET_BUCKET"                    = aws_s3_bucket.lake.bucket
    "--WAREHOUSE_PREFIX"                 = "warehouse/"
    "--ROW_COUNT_DROP_FRACTION"          = "0.30"
    "--TempDir"                          = "s3://${aws_s3_bucket.lake.bucket}/glue-temp/"
    "--conf" = join(" ", [
      "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
      "--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
      "--conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
      "--conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
      "--conf spark.sql.catalog.glue_catalog.warehouse=s3://${aws_s3_bucket.lake.bucket}/warehouse/"
    ])
  }

  depends_on = [aws_glue_catalog_database.lake, aws_s3_object.glue_script]
}

resource "aws_cloudwatch_log_group" "glue_error" {
  name              = "/aws-glue/jobs/error"
  retention_in_days = 14
}

resource "aws_cloudwatch_log_group" "glue_output" {
  name              = "/aws-glue/jobs/output"
  retention_in_days = 14
}

resource "aws_sns_topic" "operations" {
  name = "${var.project_name}-operations-${var.environment}"
}

resource "aws_sns_topic_subscription" "operations_email" {
  count     = var.billing_alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.operations.arn
  protocol  = "email"
  endpoint  = var.billing_alert_email
}

resource "aws_cloudwatch_log_metric_filter" "glue_errors" {
  name           = "${var.project_name}-glue-errors"
  log_group_name = aws_cloudwatch_log_group.glue_error.name
  pattern        = "ERROR"
  metric_transformation {
    name      = "GlueErrorCount"
    namespace = "WeatherLakehouse/Logs"
    value     = "1"
  }
}

resource "aws_cloudwatch_metric_alarm" "glue_errors" {
  alarm_name          = "${var.project_name}-glue-errors-${var.environment}"
  alarm_description   = "One or more ERROR lines were written by the Glue job."
  namespace           = "WeatherLakehouse/Logs"
  metric_name         = "GlueErrorCount"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.operations.arn]
}

resource "aws_cloudwatch_metric_alarm" "quarantine_spike" {
  alarm_name          = "${var.project_name}-quarantine-spike-${var.environment}"
  alarm_description   = "Quarantine row count exceeded 1000 in the Glue job."
  namespace           = "WeatherLakehouse"
  metric_name         = "QuarantinedRows"
  dimensions          = { JobName = local.glue_job_name }
  statistic           = "Maximum"
  period              = 3600
  evaluation_periods  = 1
  threshold           = 1000
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.operations.arn]
}

resource "aws_sns_topic" "billing" {
  provider = aws.billing
  count    = var.enable_billing_alarm ? 1 : 0
  name     = "${var.project_name}-billing-alert-${var.environment}"
}

resource "aws_sns_topic_subscription" "billing_email" {
  provider  = aws.billing
  count     = var.enable_billing_alarm && var.billing_alert_email != "" ? 1 : 0
  topic_arn = aws_sns_topic.billing[0].arn
  protocol  = "email"
  endpoint  = var.billing_alert_email
}

resource "aws_cloudwatch_metric_alarm" "estimated_charges" {
  provider            = aws.billing
  count               = var.enable_billing_alarm ? 1 : 0
  alarm_name          = "${var.project_name}-estimated-monthly-charges-${var.environment}"
  alarm_description   = "AWS estimated monthly charges reached the configured threshold."
  namespace           = "AWS/Billing"
  metric_name         = "EstimatedCharges"
  statistic           = "Maximum"
  period              = 21600
  evaluation_periods  = 1
  threshold           = var.billing_alarm_threshold_usd
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { Currency = "USD" }
  treat_missing_data  = "missing"
  alarm_actions       = [aws_sns_topic.billing[0].arn]
}
