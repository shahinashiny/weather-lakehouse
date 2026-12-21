"""Resolve and inspect public NOAA GHCN-D objects in the AWS Open Data bucket.

NOAA's bucket layout has changed over time. Do not assume that the same prefix
is used for every representation; probe the documented layouts in order.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError

SOURCE_BUCKET = "noaa-ghcn-pds"
# NOAA's current AWS walkthrough documents csv/by_year/YYYY.csv. NOAA's
# prefix-migration note also documents csv.gz/by_year/YYYY.csv.gz. Retain
# older documented layouts as fallbacks for bucket regions/objects during
# the transition.
YEAR_KEY_CANDIDATES = (
    "csv/by_year/{year}.csv",
    "csv.gz/by_year/{year}.csv.gz",
    "csv/by_year/{year}.csv.gz",
    "csv.gz/{year}.csv.gz",
    "csv/{year}.csv",
)
METADATA_KEYS = {
    "stations": "ghcnd-stations.txt",
    "countries": "ghcnd-countries.txt",
    "inventory": "ghcnd-inventory.txt",
}


@dataclass(frozen=True)
class SourceObject:
    bucket: str
    key: str
    etag: str
    last_modified: str
    size_bytes: int
    content_length: int

    @property
    def is_gzip(self) -> bool:
        return self.key.endswith(".gz")


def public_s3_client(region_name: str = "us-east-1"):
    """Create an unsigned S3 client for public source reads."""
    import boto3

    return boto3.client(
        "s3",
        region_name=region_name,
        config=Config(signature_version=UNSIGNED, retries={"max_attempts": 5, "mode": "standard"}),
    )


def _is_not_found(error: ClientError) -> bool:
    code = str(error.response.get("Error", {}).get("Code", ""))
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in {"404", "NoSuchKey", "NotFound"} or status == 404


def head_source_object(s3_client: Any, key: str, bucket: str = SOURCE_BUCKET) -> SourceObject:
    response = s3_client.head_object(Bucket=bucket, Key=key)
    modified = response.get("LastModified")
    if isinstance(modified, datetime):
        modified_text = modified.astimezone(timezone.utc).isoformat()
    else:
        modified_text = str(modified or "")
    return SourceObject(
        bucket=bucket,
        key=key,
        etag=str(response.get("ETag", "")).strip('"'),
        last_modified=modified_text,
        size_bytes=int(response.get("ContentLength", 0)),
        content_length=int(response.get("ContentLength", 0)),
    )


def find_year_object(s3_client: Any, year: int, bucket: str = SOURCE_BUCKET) -> SourceObject:
    """Find the first currently available representation for a year."""
    errors: list[str] = []
    for template in YEAR_KEY_CANDIDATES:
        key = template.format(year=year)
        try:
            return head_source_object(s3_client, key, bucket=bucket)
        except ClientError as exc:
            if _is_not_found(exc):
                errors.append(key)
                continue
            raise
    raise FileNotFoundError(
        f"No NOAA GHCN-D object found for {year}. Probed: {', '.join(errors)}. "
        "Check the live AWS bucket layout and update YEAR_KEY_CANDIDATES if NOAA changes it."
    )


def find_metadata_object(s3_client: Any, name: str, bucket: str = SOURCE_BUCKET) -> SourceObject:
    try:
        key = METADATA_KEYS[name]
    except KeyError as exc:
        raise ValueError(f"Unsupported metadata object: {name}") from exc
    return head_source_object(s3_client, key, bucket=bucket)
