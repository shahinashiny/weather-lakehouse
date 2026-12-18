"""Download changed NOAA objects and land immutable copies in the private lake bucket."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import uuid
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import ClientError

from ingestion.manifest import load_json_from_s3, put_json_to_s3, s3_uri, utc_now
from ingestion.source import (
    SOURCE_BUCKET,
    find_metadata_object,
    find_year_object,
    public_s3_client,
)


def _download_and_upload(
    source_client: Any,
    target_client: Any,
    source_bucket: str,
    source_key: str,
    target_bucket: str,
    target_key: str,
) -> str:
    """Stream via a temporary file and return a SHA-256 checksum."""
    digest = hashlib.sha256()
    with tempfile.TemporaryDirectory(prefix="ghcn-ingest-") as tmp_dir:
        local_path = Path(tmp_dir) / Path(source_key).name
        response = source_client.get_object(Bucket=source_bucket, Key=source_key)
        with local_path.open("wb") as output:
            body = response["Body"]
            while True:
                chunk = body.read(8 * 1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
                output.write(chunk)
        target_client.upload_file(
            str(local_path),
            target_bucket,
            target_key,
            ExtraArgs={
                "ServerSideEncryption": "AES256",
                "Metadata": {"source-bucket": source_bucket, "source-key": source_key},
            },
        )
    return digest.hexdigest()


def _load_manifest_state(s3_client: Any, bucket: str, key: str) -> dict:
    try:
        return load_json_from_s3(s3_client, s3_uri(bucket, key))
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in {"NoSuchKey", "404", "NotFound"} or status == 404:
            return {"objects": {}}
        raise


def _ingest_one(
    *,
    source_client: Any,
    target_client: Any,
    target_bucket: str,
    source_object: Any,
    state: dict,
    run_date: str,
    run_id: str,
    logical_name: str,
) -> dict:
    old = state.get("objects", {}).get(logical_name, {})
    unchanged = (
        old.get("source_etag") == source_object.etag
        and old.get("source_last_modified") == source_object.last_modified
        and old.get("source_size_bytes") == source_object.size_bytes
        and old.get("target_uri")
    )
    if unchanged:
        return {**old, "logical_name": logical_name, "status": "skipped_unchanged"}

    suffix = ".csv.gz" if source_object.is_gzip else Path(source_object.key).suffix
    if logical_name.startswith("observations:"):
        year = logical_name.split(":", 1)[1]
        target_key = (
            f"raw/observations/year={year}/ingest_date={run_date}/run_id={run_id}/"
            f"{year}{suffix}"
        )
    else:
        category = logical_name.split(":", 1)[1]
        target_key = (
            f"raw/{category}/ingest_date={run_date}/run_id={run_id}/"
            f"{Path(source_object.key).name}"
        )

    sha256 = _download_and_upload(
        source_client,
        target_client,
        source_object.bucket,
        source_object.key,
        target_bucket,
        target_key,
    )
    record = {
        "logical_name": logical_name,
        "status": "downloaded",
        "source_bucket": source_object.bucket,
        "source_key": source_object.key,
        "source_etag": source_object.etag,
        "source_last_modified": source_object.last_modified,
        "source_size_bytes": source_object.size_bytes,
        "sha256": sha256,
        "target_uri": s3_uri(target_bucket, target_key),
        "ingested_at": utc_now().isoformat(),
    }
    state.setdefault("objects", {})[logical_name] = record
    return record


def run_ingestion(
    *,
    target_bucket: str | None = None,
    years: list[int] | None = None,
    region_name: str | None = None,
) -> str:
    """Ingest configured years and metadata; return the run manifest S3 URI."""
    target_bucket = target_bucket or os.environ.get("WEATHER_LAKE_BUCKET")
    if not target_bucket:
        raise ValueError("Set WEATHER_LAKE_BUCKET to the private S3 lake bucket name.")
    region_name = region_name or os.environ.get("AWS_REGION", "us-east-1")
    if years is None:
        start_year = int(os.environ.get("START_YEAR", "2024"))
        end_year = int(os.environ.get("END_YEAR", "2026"))
        years = list(range(start_year, end_year + 1))

    run_time = utc_now()
    run_date = run_time.strftime("%Y-%m-%d")
    run_id = f"{run_time.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"
    state_key = "control/ingestion_manifest.json"

    source_client = public_s3_client(region_name)
    target_client = boto3.client("s3", region_name=region_name)
    state = _load_manifest_state(target_client, target_bucket, state_key)

    observations: list[dict] = []
    for year in years:
        source_obj = find_year_object(source_client, year, bucket=SOURCE_BUCKET)
        observations.append(
            _ingest_one(
                source_client=source_client,
                target_client=target_client,
                target_bucket=target_bucket,
                source_object=source_obj,
                state=state,
                run_date=run_date,
                run_id=run_id,
                logical_name=f"observations:{year}",
            )
        )

    metadata: dict[str, dict] = {}
    for name in ("stations", "countries", "inventory"):
        try:
            source_obj = find_metadata_object(source_client, name, bucket=SOURCE_BUCKET)
        except ClientError as exc:
            # Keep stations/countries required; inventory is optional for the core flow.
            code = str(exc.response.get("Error", {}).get("Code", ""))
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if name == "inventory" and (code in {"404", "NoSuchKey", "NotFound"} or status == 404):
                continue
            raise
        metadata[name] = _ingest_one(
            source_client=source_client,
            target_client=target_client,
            target_bucket=target_bucket,
            source_object=source_obj,
            state=state,
            run_date=run_date,
            run_id=run_id,
            logical_name=f"metadata:{name}",
        )

    manifest = {
        "run_id": run_id,
        "run_date": run_date,
        "created_at": run_time.isoformat(),
        "source_bucket": SOURCE_BUCKET,
        "target_bucket": target_bucket,
        "years_requested": years,
        "observation_files": observations,
        "metadata_files": metadata,
    }
    manifest_uri = put_json_to_s3(
        target_client,
        target_bucket,
        f"audit/manifests/run_id={run_id}.json",
        manifest,
    )
    state["updated_at"] = run_time.isoformat()
    put_json_to_s3(target_client, target_bucket, state_key, state)
    audit = {
        "run_id": run_id,
        "run_date": run_date,
        "status": "INGESTED",
        "manifest_uri": manifest_uri,
        "observation_files": len(observations),
        "metadata_files": len(metadata),
        "downloaded_objects": sum(x["status"] == "downloaded" for x in observations + list(metadata.values())),
        "skipped_unchanged_objects": sum(x["status"] == "skipped_unchanged" for x in observations + list(metadata.values())),
    }
    put_json_to_s3(
        target_client,
        target_bucket,
        f"audit/pipeline_runs/ingest/run_id={run_id}.json",
        audit,
    )
    print(json.dumps(audit, indent=2))
    return manifest_uri


def airflow_ingestion_callable(**_context) -> str:
    return run_ingestion()


if __name__ == "__main__":
    run_ingestion()
