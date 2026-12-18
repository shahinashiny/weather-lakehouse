"""AWS Glue Spark job: NOAA raw files -> Iceberg Silver + quarantine.

Glue job arguments are supplied by Terraform/Airflow:
  --RUN_MANIFEST_S3_URI s3://.../audit/manifests/run_id=....json
  --TARGET_BUCKET <private-lake-bucket>
  --GLUE_DATABASE weather_lakehouse
  --WAREHOUSE_PREFIX warehouse/

The script is intentionally self-contained so Terraform can upload one script.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from typing import Optional
from urllib.parse import urlparse


def _to_float(value: str) -> Optional[float]:
    try:
        return float(value.strip()) if value and value.strip() else None
    except (TypeError, ValueError):
        return None


def parse_station_line(line: str) -> Optional[dict]:
    """Parse the NOAA fixed-width ghcnd-stations.txt record format."""
    if not line or len(line) < 30:
        return None
    station_id = line[0:11].strip()
    if not station_id:
        return None
    return {
        "station_id": station_id,
        "latitude": _to_float(line[12:20]),
        "longitude": _to_float(line[21:30]),
        "elevation_m": _to_float(line[31:37]),
        "state_code": line[38:40].strip() or None,
        "station_name": line[41:71].strip() or None,
        "gsn_flag": line[72:75].strip() or None,
        "hcn_crn_flag": line[76:79].strip() or None,
        "wmo_id": line[80:85].strip() or None,
        "country_code": station_id[:2],
    }


def parse_country_line(line: str) -> Optional[dict]:
    """Parse the country lookup file (two-character code + display name)."""
    if not line or len(line) < 4:
        return None
    code = line[0:2].strip()
    name = line[3:].strip()
    if not code or not name:
        return None
    return {"country_code": code, "country_name": name}


def scale_measurement(element: str, raw_value: Optional[int]) -> tuple[Optional[float], Optional[str]]:
    """Convert NOAA integer units to Celsius or millimetres; -9999 is missing."""
    if raw_value is None or raw_value == -9999:
        return None, "°C" if element in {"TMAX", "TMIN"} else "mm"
    if element in {"TMAX", "TMIN", "PRCP"}:
        value = raw_value / 10.0
    else:
        value = float(raw_value)
    unit = "°C" if element in {"TMAX", "TMIN"} else "mm"
    return value, unit


def invalid_measurement_reason(element: str, value: Optional[float]) -> Optional[str]:
    if value is None:
        return None
    if element in {"TMAX", "TMIN"} and (value > 60.0 or value < -90.0):
        return "implausible_temperature"
    if element in {"PRCP", "SNOW", "SNWD"} and value < 0:
        return "negative_precipitation_or_snow"
    return None


def row_count_drop_exceeded(previous_count: int, current_count: int, drop_fraction: float) -> bool:
    """Return True when a refreshed annual file loses too many curated source rows."""
    if not 0.0 <= drop_fraction < 1.0:
        raise ValueError("drop_fraction must be in the range [0, 1).")
    if previous_count <= 0:
        return False
    return current_count < previous_count * (1.0 - drop_fraction)


def _s3_parts(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"Expected an S3 URI, got: {uri}")
    return parsed.netloc, parsed.path.lstrip("/")


def _read_manifest(uri: str) -> dict:
    import boto3

    bucket, key = _s3_parts(uri)
    response = boto3.client("s3").get_object(Bucket=bucket, Key=key)
    return json.loads(response["Body"].read().decode("utf-8"))


def _parse_station_df(spark, uri: str):
    from pyspark.sql import Row
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    schema = StructType([
        StructField("station_id", StringType(), False),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("elevation_m", DoubleType(), True),
        StructField("state_code", StringType(), True),
        StructField("station_name", StringType(), True),
        StructField("gsn_flag", StringType(), True),
        StructField("hcn_crn_flag", StringType(), True),
        StructField("wmo_id", StringType(), True),
        StructField("country_code", StringType(), True),
    ])
    lines = spark.sparkContext.textFile(uri)
    rows = lines.map(parse_station_line).filter(lambda x: x is not None).map(lambda x: Row(**x))
    return spark.createDataFrame(rows, schema=schema)


def _parse_country_df(spark, uri: str):
    from pyspark.sql import Row
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType([
        StructField("country_code", StringType(), False),
        StructField("country_name", StringType(), False),
    ])
    lines = spark.sparkContext.textFile(uri)
    rows = lines.map(parse_country_line).filter(lambda x: x is not None).map(lambda x: Row(**x))
    return spark.createDataFrame(rows, schema=schema)


def _merge_iceberg(spark, frame, full_table_name: str, key_columns: list[str], partition_columns: list[str] | None = None):
    """Create an Iceberg table if needed, then idempotently merge a staged DataFrame."""
    database, table = full_table_name.split(".", 1)
    schema = frame.schema
    columns_sql = ",\n".join(f"`{field.name}` {field.dataType.simpleString()}" for field in schema.fields)
    partition_sql = f" PARTITIONED BY ({', '.join(partition_columns)})" if partition_columns else ""
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS glue_catalog.{database}.{table} "
        f"({columns_sql}) USING iceberg{partition_sql} "
        "TBLPROPERTIES ('format-version'='2')"
    )
    view_name = f"staged_{table}"
    frame.createOrReplaceTempView(view_name)
    all_columns = [field.name for field in schema.fields]
    key_predicate = " AND ".join(f"t.`{c}` = s.`{c}`" for c in key_columns)
    update_columns = [c for c in all_columns if c not in key_columns]
    update_sql = ", ".join(f"t.`{c}` = s.`{c}`" for c in update_columns)
    insert_cols = ", ".join(f"`{c}`" for c in all_columns)
    insert_vals = ", ".join(f"s.`{c}`" for c in all_columns)
    matched_clause = f"WHEN MATCHED AND s.ingested_at >= t.ingested_at THEN UPDATE SET {update_sql}" if "ingested_at" in all_columns else f"WHEN MATCHED THEN UPDATE SET {update_sql}"
    spark.sql(
        f"MERGE INTO glue_catalog.{database}.{table} t USING {view_name} s ON {key_predicate} "
        f"{matched_clause} WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
    )


def main() -> None:
    from awsglue.utils import getResolvedOptions
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME", "RUN_MANIFEST_S3_URI", "TARGET_BUCKET", "GLUE_DATABASE",
            "WAREHOUSE_PREFIX", "ROW_COUNT_DROP_FRACTION",
        ],
    )
    manifest = _read_manifest(args["RUN_MANIFEST_S3_URI"])
    target_bucket = args["TARGET_BUCKET"]
    database = args["GLUE_DATABASE"]
    warehouse = f"s3://{target_bucket}/{args['WAREHOUSE_PREFIX'].strip('/')}/"

    spark = (
        SparkSession.builder.appName("noaa-ghcn-silver")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.glue_catalog.warehouse", warehouse)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    run_id = manifest["run_id"]
    run_date = manifest["run_date"]
    observation_files = manifest.get("observation_files", [])
    # The ingest DAG includes unchanged objects in the manifest so the source
    # snapshot remains auditable. Transform only newly landed yearly files;
    # a changed year is a complete NOAA annual file and is MERGEd in Silver.
    changed_observation_files = [
        item for item in observation_files
        if item.get("target_uri") and item.get("status") != "skipped_unchanged"
    ]
    observation_paths = [item["target_uri"] for item in changed_observation_files]

    metadata_files = manifest.get("metadata_files", {})
    stations_uri = metadata_files.get("stations", {}).get("target_uri")
    countries_uri = metadata_files.get("countries", {}).get("target_uri")
    if not stations_uri or not countries_uri:
        raise RuntimeError("Run manifest must contain station and country metadata URIs.")

    # Metadata files are small enough to refresh on every transform run. Their
    # MERGEs are idempotent and allow station corrections to be applied even
    # when none of the annual observation files changed.
    stations = (
        _parse_station_df(spark, stations_uri)
        .dropDuplicates(["station_id"])
        .withColumn("country_code", F.substring("station_id", 1, 2))
        .withColumn("ingested_at", F.to_timestamp(F.lit(manifest["created_at"])))
    )
    countries = (
        _parse_country_df(spark, countries_uri)
        .dropDuplicates(["country_code"])
        .withColumn("ingested_at", F.to_timestamp(F.lit(manifest["created_at"])))
    )
    _merge_iceberg(spark, stations, f"{database}.silver_weather_stations", ["station_id"])
    _merge_iceberg(spark, countries, f"{database}.silver_countries", ["country_code"])

    raw_count = 0
    accepted_count = 0
    quarantine_count = 0

    if observation_paths:
        observation_schema = StructType(
            [StructField(name, StringType(), True) for name in [
                "station_id", "date_raw", "element", "data_value_raw",
                "m_flag", "q_flag", "s_flag", "obs_time",
            ]]
        )
        frames = []
        observation_by_uri = {
            item["target_uri"]: item for item in changed_observation_files
        }
        for uri in observation_paths:
            metadata = observation_by_uri[uri]
            current = (
                spark.read.option("header", "false")
                .option("mode", "PERMISSIVE")
                .schema(observation_schema)
                .csv(uri)
                .withColumn("source_year", F.lit(int(metadata["logical_name"].split(":", 1)[1])))
                .withColumn("source_etag", F.lit(metadata.get("source_etag", "")))
                .withColumn("ingested_at", F.to_timestamp(F.lit(metadata.get("ingested_at") or manifest["created_at"])))
            )
            frames.append(current)
        raw = frames[0]
        for frame in frames[1:]:
            raw = raw.unionByName(frame)

        typed = (
            raw.withColumn("station_id", F.trim("station_id"))
            .withColumn("date_string", F.trim("date_raw"))
            .withColumn("observation_date", F.to_date("date_string", "yyyyMMdd"))
            .withColumn("element", F.trim("element"))
            .withColumn("data_value_int", F.col("data_value_raw").cast("int"))
            .withColumn("m_flag", F.trim("m_flag"))
            .withColumn("q_flag", F.trim("q_flag"))
            .withColumn("s_flag", F.trim("s_flag"))
            .withColumn("obs_time", F.trim("obs_time"))
            .withColumn("country_code", F.substring("station_id", 1, 2))
        )
        typed = typed.withColumn(
            "value",
            F.when(F.col("data_value_int").isNull() | (F.col("data_value_int") == -9999), F.lit(None).cast("double"))
            .when(F.col("element").isin("TMAX", "TMIN", "PRCP"), F.col("data_value_int") / F.lit(10.0))
            .otherwise(F.col("data_value_int").cast("double")),
        ).withColumn(
            "value_unit",
            F.when(F.col("element").isin("TMAX", "TMIN"), F.lit("°C")).otherwise(F.lit("mm")),
        )

        # A changed annual file is an entire refreshed year. Resolve duplicate
        # station/date/element keys to the most recently ingested source copy.
        dedupe_window = Window.partitionBy("station_id", "observation_date", "element").orderBy(
            F.col("ingested_at").desc(), F.col("source_etag").desc()
        )
        typed = typed.withColumn("_row_num", F.row_number().over(dedupe_window)).filter(F.col("_row_num") == 1).drop("_row_num")

        station_keys = stations.select("station_id").dropDuplicates()
        enriched = typed.join(station_keys.withColumn("station_found", F.lit(True)), "station_id", "left")

        # Exclude already-flagged, missing and physically implausible values
        # when checking daily temperature consistency. A bad TMAX/TMIN pair
        # quarantines those temperature rows, not unrelated rainfall/snow.
        qa_usable = enriched.filter(
            (F.coalesce(F.col("q_flag"), F.lit("")) == "")
            & F.col("observation_date").isNotNull()
            & F.col("data_value_int").isNotNull()
            & (F.col("data_value_int") != -9999)
            & (F.col("value") <= 60.0)
            & (F.col("value") >= -90.0)
        )
        daily_extremes = (
            qa_usable.groupBy("station_id", "observation_date")
            .agg(
                F.max(F.when(F.col("element") == "TMAX", F.col("value"))).alias("tmax_c"),
                F.max(F.when(F.col("element") == "TMIN", F.col("value"))).alias("tmin_c"),
            )
            .withColumn(
                "temp_pair_invalid",
                F.col("tmax_c").isNotNull() & F.col("tmin_c").isNotNull() & (F.col("tmax_c") < F.col("tmin_c")),
            )
            .select("station_id", "observation_date", "temp_pair_invalid")
        )
        enriched = enriched.join(daily_extremes, ["station_id", "observation_date"], "left")

        enriched = enriched.withColumn("reason_array", F.expr("filter(array(" + ",".join([
            "if(station_id is null or length(station_id) <> 11, 'invalid_station_id', cast(null as string))",
            "if(observation_date is null, 'malformed_date', cast(null as string))",
            "if(element is null or element not in ('TMAX','TMIN','PRCP','SNOW','SNWD'), 'unsupported_element', cast(null as string))",
            "if(coalesce(q_flag,'') <> '', 'nonblank_quality_flag', cast(null as string))",
            "if(data_value_raw is not null and trim(data_value_raw) <> '' and data_value_int is null, 'invalid_data_value', cast(null as string))",
            "if(station_found is null, 'unknown_station', cast(null as string))",
            "if((element in ('TMAX','TMIN') and (value > 60 or value < -90)) or (element in ('PRCP','SNOW','SNWD') and value < 0), 'implausible_measurement', cast(null as string))",
            "if(element in ('TMAX','TMIN') and coalesce(temp_pair_invalid,false), 'tmax_below_tmin', cast(null as string))",
        ]) + "), x -> x is not null)"))
        enriched = enriched.withColumn("quarantine_reason", F.concat_ws("|", F.col("reason_array")))
        enriched = enriched.withColumn("run_date", F.lit(run_date)).withColumn("run_id", F.lit(run_id))

        quarantine = enriched.filter(F.size("reason_array") > 0)
        accepted = enriched.filter(F.size("reason_array") == 0)

        quarantine_count = quarantine.count()
        accepted_count = accepted.count()
        raw_count = typed.count()

        # Compare the current accepted row population with the previously
        # curated Silver population for each changed annual file. Doing this
        # after quality screening keeps both sides of the comparison aligned.
        drop_fraction = float(args["ROW_COUNT_DROP_FRACTION"])
        if not 0.0 <= drop_fraction < 1.0:
            raise ValueError("ROW_COUNT_DROP_FRACTION must be in the range [0, 1).")
        table_identifier = f"glue_catalog.{database}.silver_weather_observations"
        if spark.catalog.tableExists(table_identifier):
            changed_years = sorted({
                int(item["logical_name"].split(":", 1)[1])
                for item in changed_observation_files
            })
            previous_counts = {
                row["source_year"]: row["count"]
                for row in (
                    spark.table(table_identifier)
                    .filter(F.col("source_year").isin(changed_years))
                    .groupBy("source_year")
                    .count()
                    .collect()
                )
            }
            current_counts = {
                row["source_year"]: row["count"]
                for row in accepted.groupBy("source_year").count().collect()
            }
            for source_year in changed_years:
                previous_count = int(previous_counts.get(source_year, 0))
                current_count = int(current_counts.get(source_year, 0))
                if row_count_drop_exceeded(previous_count, current_count, drop_fraction):
                    raise RuntimeError(
                        f"Row-count drop guard failed for {source_year}: "
                        f"accepted_current={current_count}, silver_previous={previous_count}, "
                        f"allowed_drop={drop_fraction:.0%}. Silver was not merged."
                    )

        if quarantine_count:
            (
                quarantine.select(
                    "station_id", "date_raw", "observation_date", "element", "data_value_raw",
                    "value", "m_flag", "q_flag", "s_flag", "obs_time", "source_year",
                    "source_etag", "quarantine_reason", "run_date", "run_id",
                )
                .withColumnRenamed("quarantine_reason", "reason")
                .write.mode("overwrite")
                .partitionBy("run_date", "reason")
                .parquet(f"s3://{target_bucket}/quarantine/observations/run_id={run_id}/")
            )

        silver = accepted.select(
            "station_id", "observation_date", "element", "value", "value_unit",
            "data_value_int", "m_flag", "q_flag", "s_flag", "obs_time", "country_code",
            "source_year", "source_etag", "ingested_at",
            F.year("observation_date").alias("year"),
            F.month("observation_date").alias("month"),
        )
        _merge_iceberg(
            spark,
            silver,
            f"{database}.silver_weather_observations",
            ["station_id", "observation_date", "element"],
            ["year", "month"],
        )

    report = {
        "run_id": run_id,
        "run_date": run_date,
        "observation_files_in_manifest": len(observation_files),
        "observation_files_processed": len(observation_paths),
        "raw_deduplicated_rows": int(raw_count),
        "accepted_rows": int(accepted_count),
        "quarantined_rows": int(quarantine_count),
        "quarantine_rate": float(quarantine_count / raw_count) if raw_count else 0.0,
        "silver_table": f"{database}.silver_weather_observations",
        "quarantine_uri": f"s3://{target_bucket}/quarantine/observations/run_id={run_id}/",
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    import boto3

    s3 = boto3.client("s3")
    s3.put_object(
        Bucket=target_bucket,
        Key=f"audit/data_quality/run_date={run_date}/run_id={run_id}.json",
        Body=json.dumps(report, indent=2).encode("utf-8"),
        ContentType="application/json",
        ServerSideEncryption="AES256",
    )
    try:
        boto3.client("cloudwatch").put_metric_data(
            Namespace="WeatherLakehouse",
            MetricData=[
                {"MetricName": "AcceptedRows", "Value": accepted_count, "Unit": "Count", "Dimensions": [{"Name": "JobName", "Value": args["JOB_NAME"]}]},
                {"MetricName": "QuarantinedRows", "Value": quarantine_count, "Unit": "Count", "Dimensions": [{"Name": "JobName", "Value": args["JOB_NAME"]}]},
            ],
        )
    except Exception as exc:  # metrics must not invalidate a successful table write
        print(f"WARNING: could not publish CloudWatch custom metrics: {exc}")

    # Queryable Iceberg run ledger complements the immutable JSON audit record.
    from pyspark.sql import Row

    ledger = spark.createDataFrame(
        [Row(
            run_id=run_id,
            run_date=run_date,
            status="SUCCEEDED",
            observation_files_count=len(observation_paths),
            rows_after_deduplication=int(raw_count),
            accepted_rows=int(accepted_count),
            quarantined_rows=int(quarantine_count),
            quarantine_rate=float(report["quarantine_rate"]),
            created_at=datetime.now(timezone.utc).replace(tzinfo=None),
        )]
    )
    _merge_iceberg(spark, ledger, f"{database}.pipeline_runs", ["run_id"])

    print(json.dumps(report, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
