# Terraform infrastructure

This module provisions a private S3 lake bucket, Glue Catalog database, Glue Spark job, Athena engine v3 workgroup with a per-query bytes-scanned cutoff, CloudWatch log alarms, and an optional billing alarm in `us-east-1`.

## Apply carefully

1. Copy `terraform.tfvars.example` to `terraform.tfvars` and set a valid email if you want SNS notifications.
2. Verify the AWS CLI identity with `aws sts get-caller-identity`.
3. Run `terraform init`, `terraform fmt`, `terraform validate`, then `terraform plan`.
4. Review the plan and only then run `terraform apply`.
5. Confirm the SNS email subscription (if configured).

The billing metric alarm requires billing alerts/estimated-charge metrics to be enabled in the AWS Billing console. Billing metrics are published in `us-east-1`.

## Destroy

When finished, run `terraform destroy` from this directory. The bucket is configured with `force_destroy = false`, so empty the bucket first; this intentionally prevents accidental deletion of raw and curated data. Review and remove the data only when you are certain it is no longer needed.
