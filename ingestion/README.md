# Ingestion module

`python -m ingestion.run_ingestion` probes the public NOAA bucket for the configured year files, compares ETag/LastModified/size with an S3 control manifest, then copies changed source objects to immutable, run-stamped prefixes in the private lake bucket.

Required environment variables:

- `WEATHER_LAKE_BUCKET`: destination bucket created by Terraform.
- `AWS_REGION`: destination region (defaults to `us-east-1`).
- `START_YEAR` / `END_YEAR`: inclusive range (defaults to 2024–2026).

The source client uses unsigned AWS requests. The destination client uses the normal boto3 credential chain. ETags are treated as opaque change tokens, not as MD5 checksums; a SHA-256 is calculated after download. Each run manifest contains the latest known target URI for every configured year, including unchanged years. The Glue transform uses the `status` field to process only changed annual files while retaining the full source snapshot for auditability.
