output "lake_bucket_name" {
  value       = aws_s3_bucket.lake.bucket
  description = "Private S3 lake bucket for Raw, Quarantine, Iceberg warehouse and Athena results."
}

output "glue_database_name" {
  value = aws_glue_catalog_database.lake.name
}

output "glue_job_name" {
  value = aws_glue_job.transform.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lake.name
}

output "athena_staging_dir" {
  value = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
}

output "operations_sns_topic_arn" {
  value = aws_sns_topic.operations.arn
}
