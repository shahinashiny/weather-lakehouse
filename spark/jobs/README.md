# AWS Glue Spark job

`glue_transform_weather.py` is uploaded to the private lake bucket by Terraform and executed as an AWS Glue Spark job. It reads the exact object URIs in the ingestion run manifest, parses NOAA's fixed-width station/country metadata, deduplicates observations, quarantines records that fail defined rules, and MERGEs accepted rows into Iceberg Silver tables registered in Glue Catalog.

The Spark job requires Glue's Iceberg runtime (`--datalake-formats=iceberg`) and the `glue_catalog` Spark catalog configuration. It does not run inside the local Airflow container: Airflow submits the job to AWS Glue.
