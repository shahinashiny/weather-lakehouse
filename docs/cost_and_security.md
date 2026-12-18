# Cost and security guardrails

## Cost guardrails

- Athena workgroup enforces a default 5 GiB scan cutoff per query.
- Glue starts at two G.1X workers with a 30-minute timeout and one retry.
- Keep Airflow in local Docker; do not create MWAA.
- Enable the optional estimated monthly charges alarm in us-east-1 and confirm SNS email subscription.
- S3 lifecycle policies expire Raw and Quarantine objects after configurable retention periods. Change these only after considering reproducibility and lineage needs.
- QuickSight incurs separate account/user/SPICE charges. Review current pricing before enabling it.

## Security controls

- Private S3 bucket with public access blocked, versioning and SSE-S3 encryption.
- No AWS keys are committed. The local Airflow container mounts the host AWS profile read-only.
- Glue IAM role is scoped to the lake bucket and the project's Glue database where practical.
- Terraform state may include resource metadata; use a secured remote backend for team/production deployments. The sample intentionally uses local state for learning.
- Keep `.env`, `terraform.tfvars`, state files and credentials out of Git.
- The source NOAA bucket is read anonymously; destination writes use the user's AWS identity or Glue role.
