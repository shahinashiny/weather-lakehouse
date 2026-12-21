# NOAA Global Weather Data Lakehouse

[![CI](https://github.com/shahinashiny/weather-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/shahinashiny/weather-lakehouse/actions/workflows/ci.yml)

A portfolio-ready Data Engineering reference implementation built on the NOAA Global Historical Climatology Network Daily (GHCN-D) dataset. The repository includes checksum-aware ingestion, immutable Raw storage, PySpark transformations, Iceberg Silver/Gold tables, dbt-athena dimensional models, local Airflow orchestration, Terraform infrastructure, data-quality quarantine, and Athena-ready analytics models.

> **Implementation status:** The source repository is public. GitHub Actions validates Python linting/tests, Terraform formatting/validation, and dbt project parsing. The end-to-end AWS pipeline and QuickSight dashboard are not yet deployed in a live AWS account; follow the deployment phases below to provision and run them in your account.
>
> **Data caveat:** GHCN-D is an observational weather dataset. A three-year portfolio window is useful for recent weather-pattern analysis, not for asserting long-term climate trends.

## Architecture

```mermaid
flowchart TD
  A[NOAA GHCN-D public S3] --> B[Airflow DAG 1: checksum-aware ingestion]
  B --> C[S3 Raw: immutable run-stamped objects]
  C --> D[Airflow DAG 2: AWS Glue Spark]
  D --> E[PySpark parse, clean, dedupe]
  E --> F{Quality checks}
  F -->|Rejected| G[S3 Quarantine + reason]
  F -->|Accepted| H[Iceberg Silver tables]
  H --> I[Airflow DAG 3: dbt-athena]
  I --> J[Iceberg Gold dimensions, facts and marts]
  J --> K[Glue Catalog + Athena engine v3]
  K --> L[QuickSight / Power BI / Streamlit]
  D --> M[CloudWatch logs + metrics]
  B --> N[S3 run manifests + audit records]
```

See [`docs/architecture.mmd`](docs/architecture.mmd) for the editable Mermaid source.

## Technology stack

- **Ingestion:** Python, boto3, S3 public unsigned reads, ETag/LastModified/size comparisons, SHA-256 audit checksums.
- **Orchestration:** Apache Airflow in local Docker using LocalExecutor and PostgreSQL metadata database.
- **Processing:** AWS Glue Spark job, PySpark, Apache Iceberg.
- **Lake storage:** Amazon S3 Raw / Quarantine / Iceberg warehouse prefixes.
- **Catalog/query:** AWS Glue Data Catalog, Amazon Athena engine v3.
- **Transformations:** dbt-athena 1.11.3, incremental Iceberg merge models, dbt tests (isolated virtual environment in the Airflow image).
- **Infrastructure/operations:** Terraform, IAM, CloudWatch, SNS, Athena scan cutoff, optional estimated-charge alarm.
- **CI:** GitHub Actions, Ruff, pytest, Terraform format/validation.
- **BI:** Amazon QuickSight (recommended); Power BI via Athena ODBC is an optional alternative.

## NOAA source paths and path discovery

NOAA's GHCN-D prefixes are being updated. The AWS walkthrough documents `s3://noaa-ghcn-pds/csv/by_year/YYYY.csv`; NOAA's prefix-migration note documents both `csv/by_year/YYYY.csv` and the compressed `csv.gz/by_year/YYYY.csv.gz` layout, with Parquet also being introduced. The ingestion job currently reads the CSV representations and probes multiple documented/compatibility paths rather than assuming one prefix is always available.

Current CSV path candidate order in `ingestion/source.py`:

1. `csv/by_year/{year}.csv` (AWS walkthrough)
2. `csv.gz/by_year/{year}.csv.gz` (NOAA prefix-migration documentation)
3. `csv/by_year/{year}.csv.gz` (compatibility probe)
4. `csv.gz/{year}.csv.gz` (legacy compressed layout)
5. `csv/{year}.csv` (legacy uncompressed layout)

The announced Parquet layout is not yet used by this CSV-oriented ingestion job. Check the live bucket before running ingestion:

```bash
python scripts/check_noaa_paths.py 2024 2025 2026
```

References: [NOAA prefix-migration note](https://github.com/NOAA-Big-Data-Program/nodd-data-docs/blob/main/GHCN-D/Readme.md), [AWS walkthrough](https://aws.amazon.com/blogs/publicsector/how-to-use-data-from-the-aws-open-data-program-in-amazon-bedrock/), and [AWS Open Data NOAA GHCN-D README](https://github.com/awslabs/open-data-docs/blob/main/docs/noaa/noaa-ghcn/README.md).

Probe the live bucket before ingestion:

```bash
python scripts/check_noaa_paths.py 2024 2025 2026
```

Metadata objects are read from the bucket root: `ghcnd-stations.txt`, `ghcnd-countries.txt`, and optionally `ghcnd-inventory.txt`.

## Repository structure

```text
weather-lakehouse/
├── ingestion/                  # Public source discovery, ETag manifest, S3 landing
├── spark/jobs/                 # Self-contained AWS Glue PySpark/Iceberg job
├── dbt/                        # dbt-athena staging, dimensions, facts, Gold marts and tests
├── airflow/dags/               # Three chained DAGs: ingest -> transform -> dbt
├── infra/terraform/            # S3, IAM, Glue, Athena, CloudWatch and billing alarm
├── tests/                      # Local helper/unit tests
├── notebooks/                  # Source profiling notebook
├── dashboard/                  # QuickSight setup and analyst SQL
├── docs/                       # Architecture and data dictionary
├── scripts/                    # Source path probe
├── .github/workflows/ci.yml    # Automated tests and Terraform validation
├── Dockerfile                  # Local Airflow image with AWS provider + dbt-athena
└── docker-compose.yml          # Local Airflow + PostgreSQL
```

## Prerequisites

- Python 3.11
- Docker Desktop with Docker Compose v2
- Terraform 1.6+
- AWS CLI v2 configured with credentials for your own AWS account
- AWS permissions to create S3, IAM, Glue, Athena, CloudWatch and SNS resources

The source NOAA bucket is public; AWS credentials are needed only for the destination S3 bucket and your AWS services.

## Phase 1 — Explore and validate the data locally

```bash
python -m venv .venv
# macOS/Linux
source .venv/bin/activate
# Windows PowerShell
# .venv\Scripts\Activate.ps1

pip install -r requirements-dev.txt
python scripts/check_noaa_paths.py 2024 2025 2026
pytest -q
```

Run the reproducible live-source profiler:

```bash
python scripts/profile_noaa_sample.py 2024 2025 2026 --sample-mb 1 --segments 5 --output-dir artifacts/noaa-profile
```

For each uncompressed annual CSV, the profiler samples five 1 MiB byte ranges spread across the object and reports element distributions, sampled date span, distinct sampled station IDs, quality flags, missing sentinels, duplicate keys within the sample, and unit-normalized value statistics. It streams the fixed-width station metadata file in full to count station IDs and validate coordinate bounds. It writes JSON and Markdown outputs to `artifacts/noaa-profile/`.

Open `notebooks/01_profiling.ipynb` to run the profiler and inspect the resulting summaries. The `Verify live NOAA GHCN-D S3 paths` GitHub Actions job also runs the profiler and uploads the generated reports as a workflow artifact. Observation sample statistics are not full annual totals. The measured profile from 2026-12-21 is committed at [docs/data_profile.md](docs/data_profile.md).

## Phase 2 — Provision AWS infrastructure (manual approval point)

**This step creates AWS resources and can incur charges. Do not run `terraform apply` until you have reviewed the plan.**

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars
# Edit region, alert email and billing threshold as appropriate.
aws sts get-caller-identity
terraform init
terraform fmt -check -recursive
terraform validate
terraform plan
# Review every resource and estimated costs before proceeding.
terraform apply
terraform output
```

Copy the output bucket, Glue job, database, Athena workgroup, staging directory and SNS topic into the root `.env` file. Set `WEATHER_LAKE_BUCKET`, `GLUE_JOB_NAME`, `GLUE_DATABASE`, `ATHENA_WORKGROUP`, `ATHENA_S3_STAGING_DIR`, and `OPERATIONS_SNS_TOPIC_ARN`. The AWS identity used by local Airflow must be allowed to read/write the lake bucket, start and inspect the Glue job, run Athena queries, read/write Glue Catalog tables through dbt, and publish to the SNS operations topic.

Terraform creates:

- A private, versioned, encrypted S3 lake bucket with lifecycle policies.
- A Glue Data Catalog database and an AWS Glue 5.0 Spark job.
- The Glue job script upload and IAM service role.
- An Athena engine v3 workgroup with a 5 GiB default per-query scan cutoff.
- CloudWatch log groups, Glue error/quarantine alarms and an SNS topic.
- An optional estimated-charge alarm in `us-east-1` (requires AWS billing metrics to be enabled).

Terraform does **not** start the Glue job, ingest NOAA data, or create QuickSight users/dashboards. Those are explicit follow-on actions.

## Phase 3 — Start local Airflow

From the repository root:

```bash
cp .env.example .env
# Edit .env and fill in the Terraform outputs. Never commit .env.
# Ensure your AWS profile is available to Docker at ~/.aws.
docker compose up --build airflow-init
docker compose up -d
```

Open `http://localhost:8080`. The default local login is `admin` / `admin`; change it in `.env` before use. Airflow runs locally. AWS Glue performs the Spark work in AWS; Spark is not running inside the Airflow container.

The DAGs are intentionally chained:

1. `noaa_ghcn_ingest`: probes source paths, downloads changed yearly files and metadata, writes immutable Raw objects, control manifest and audit JSON, then triggers DAG 2.
2. `noaa_ghcn_transform`: submits the exact manifest to the Terraform-created Glue Spark job. Glue refreshes station/country metadata on each run but processes only newly landed annual observation files; unchanged years are not re-read. It then triggers DAG 3.
3. `noaa_ghcn_gold_dbt`: runs `dbt deps` and `dbt build` against Athena to materialize and test Gold Iceberg models.

For an initial manual test, trigger `noaa_ghcn_ingest` only after AWS infrastructure and `.env` values are set.

## Phase 4 — dbt profile and Athena

The container uses `dbt/profiles.yml.example` as the pattern. The local Airflow image includes the dbt Athena adapter in a separate virtual environment. The profile reads:

- `AWS_REGION`
- `ATHENA_S3_STAGING_DIR`
- `ATHENA_WORKGROUP`
- `DBT_SCHEMA`

The adapter uses the standard boto3 credential chain from the mounted AWS profile. If you use an assumed role or SSO profile, ensure the profile is available to the Airflow container and refresh credentials before running.

## Data layers

| Layer | Location | Contents |
|---|---|---|
| Raw | `s3://<bucket>/raw/` | Original NOAA files, immutable by ingestion run |
| Quarantine | `s3://<bucket>/quarantine/` | Rejected rows and explicit rejection reason |
| Silver | `glue_catalog.weather_lakehouse.silver_*` | Deduplicated long-format Iceberg tables |
| Gold | `glue_catalog.weather_lakehouse.*` | dbt dimensions, observation fact, daily and monthly marts |
| Audit | `s3://<bucket>/audit/` | Run manifests, pipeline status and data-quality summaries |

### Gold model grain

- `dim_weather_station`: one row per station.
- `dim_country`: one row per country code.
- `dim_date`: one row per observed date.
- `dim_weather_element`: one row per supported NOAA element.
- `fact_weather_observations`: one row per station/date/element.
- `gold_daily_weather`: one row per station/date, pivoted to max/min temperature, precipitation, snowfall and snow depth.
- `gold_monthly_weather`: one row per station/year/month.
- `pipeline_runs`: one row per transformed run, with row counts, quarantine rate and status.
- `gold_pipeline_quality`: dbt-served run history for the QuickSight coverage/quality page.

## Quality policy

The initial project rules are documented in [`docs/data_dictionary.md`](docs/data_dictionary.md). They are engineering screening rules, not a replacement for NOAA's own QA methodology. Nonblank NOAA quality flags, malformed dates, invalid station IDs, unsupported elements, unknown stations, physically implausible values and invalid TMAX/TMIN pairs are quarantined. `-9999` is converted to NULL. Duplicate station/date/element rows keep the latest ingested version. A changed annual source file is checked against the previous Silver row count for that year; a drop greater than the configured 30% threshold fails before merging.

## Dashboard

Create the Athena data source in QuickSight and use only Gold tables. Suggested pages:

1. Overview — stations reporting, date range, processed rows and quality counts.
2. Temperature — highest TMAX stations and selected-region trends.
3. Rainfall — monthly totals by country.
4. Snowfall — daily/monthly patterns.
5. Coverage and quality — sparse stations and quarantine summaries.
6. Country comparison — Canada default with country selector.

Detailed setup: [`dashboard/quicksight_setup.md`](dashboard/quicksight_setup.md). Analyst SQL: [`dashboard/analytics_queries.sql`](dashboard/analytics_queries.sql).

## CI and tests

```bash
make install
make test
make lint
terraform -chdir=infra/terraform fmt -recursive
```

GitHub Actions runs Python tests/lint and Terraform formatting/validation on pull requests and pushes.

## Cost and safety notes

- Athena workgroup enforces a 5 GiB per-query scan cutoff by default; adjust only after reviewing the query and expected scan.
- Glue Spark job uses two G.1X workers and a 30-minute timeout as a starter profile. Tune only after measuring.
- Keep Airflow local; this project deliberately does not create MWAA.
- S3 lifecycle rules expire Raw after 365 days and Quarantine after 60 days by default. Change these values if retaining source snapshots is important.
- QuickSight, S3 storage/requests, Glue runtime, Athena scans, CloudWatch logs/metrics, and network transfer can incur charges. QuickSight may require a separate subscription.
- The billing alarm is an alert, not a spend cap. It requires billing metrics to be enabled and can lag actual charges.
- `terraform destroy` does not automatically empty the S3 bucket (`force_destroy=false`). Empty/archive it manually only after verifying that the data is no longer needed.

## Cleanup

1. Pause the Airflow DAGs and stop local services: `docker compose down`.
2. Export any dashboard/screenshots/metrics you want to keep.
3. Review the S3 bucket contents and save anything needed.
4. Empty the bucket intentionally, then run `terraform destroy` from `infra/terraform`.
5. Verify the Glue job, Athena workgroup, IAM role, CloudWatch log groups, alarms and SNS subscriptions are removed.

## Resume-use note

Use this project in your resume only after you have implemented and tested each claimed component. Add measured metrics (input rows, accepted/quarantined rows, job runtime, bytes scanned, storage reduction, query latency) from your own run; do not invent performance numbers.

## Dataset attribution

The project uses NOAA's Global Historical Climatology Network Daily (GHCN-Daily), Version 3. NOAA requests attribution for unaltered NOAA data; do not state or imply NOAA endorsement or affiliation. Cite the actual subset and access date used in the published project. NOAA's dataset reference is Menne et al. (2012), *Global Historical Climatology Network - Daily (GHCN-Daily)*, NOAA National Centers for Environmental Information, DOI: [10.7289/V5D21VHZ](https://doi.org/10.7289/V5D21VHZ). The methods overview is Menne et al. (2012), *An overview of the Global Historical Climatology Network-Daily Database*, Journal of Atmospheric and Oceanic Technology, 29, 897–910.
