"""Probe the live NOAA S3 bucket for yearly object paths without AWS credentials."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Support direct execution as: python scripts/check_noaa_paths.py ...
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.source import find_year_object, public_s3_client  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("years", nargs="+", type=int, help="Years to probe, e.g. 2024 2025 2026")
    args = parser.parse_args()
    client = public_s3_client()
    for year in args.years:
        obj = find_year_object(client, year)
        print(f"{year}: s3://{obj.bucket}/{obj.key} ({obj.size_bytes:,} bytes, ETag={obj.etag})")


if __name__ == "__main__":
    main()
