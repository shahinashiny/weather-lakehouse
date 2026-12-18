variable "project_name" {
  description = "Short project identifier used in resource names."
  type        = string
  default     = "weather-lakehouse"
}

variable "environment" {
  description = "Deployment environment."
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "AWS region for the data lake and analytics services."
  type        = string
  default     = "us-east-1"
}

variable "glue_database_name" {
  description = "Glue Data Catalog database name."
  type        = string
  default     = "weather_lakehouse"
}

variable "glue_version" {
  description = "AWS Glue runtime version."
  type        = string
  default     = "5.0"
}

variable "glue_worker_type" {
  description = "Glue worker size; G.1X keeps the initial demo modest."
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of Glue workers. Increase only after measuring runtime and cost."
  type        = number
  default     = 2
}

variable "athena_bytes_scanned_cutoff" {
  description = "Per-query Athena scan cutoff in bytes. Default is 5 GiB."
  type        = number
  default     = 5368709120
}

variable "raw_expiration_days" {
  description = "Expire private raw snapshots after this many days; null disables expiry."
  type        = number
  default     = 365
}

variable "quarantine_expiration_days" {
  description = "Expire quarantine objects after this many days."
  type        = number
  default     = 60
}

variable "enable_billing_alarm" {
  description = "Create a monthly estimated-charge CloudWatch alarm in us-east-1."
  type        = bool
  default     = true
}

variable "billing_alarm_threshold_usd" {
  description = "Estimated monthly AWS charges that trigger the billing alarm."
  type        = number
  default     = 20
}

variable "billing_alert_email" {
  description = "Optional email subscriber for billing/operations SNS notifications."
  type        = string
  default     = ""
}
