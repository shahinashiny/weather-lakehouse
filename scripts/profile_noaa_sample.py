"""Profile small, distributed samples of live NOAA GHCN-D annual CSV objects.

Uncompressed objects are sampled with deterministic byte ranges spread across the
file. Gzip objects are sampled from a bounded prefix because ordinary gzip streams
are not directly seekable without an indexed format.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import zlib
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion.source import (  # noqa: E402
    SOURCE_BUCKET,
    find_metadata_object,
    find_year_object,
    public_s3_client,
)

CORE_ELEMENTS = {"TMAX", "TMIN", "PRCP", "SNOW", "SNWD"}


def parse_observation_row(row: list[str]) -> dict[str, Any]:
    """Parse one NOAA Summary-of-the-Day CSV row."""
    if len(row) < 7:
        raise ValueError("expected_at_least_7_fields")
    station_id, date_text, element = row[0].strip(), row[1].strip(), row[2].strip()
    if len(station_id) != 11:
        raise ValueError("invalid_station_id")
    observation_date = datetime.strptime(date_text, "%Y%m%d").date()
    value_text = row[3].strip()
    return {
        "station_id": station_id,
        "observation_date": observation_date,
        "element": element,
        "data_value": int(value_text) if value_text else None,
        "m_flag": row[4].strip() if len(row) > 4 else "",
        "q_flag": row[5].strip() if len(row) > 5 else "",
        "s_flag": row[6].strip() if len(row) > 6 else "",
        "obs_time": row[7].strip() if len(row) > 7 else "",
    }


def convert_measurement(element: str, raw_value: int | None) -> float | None:
    """Convert NOAA tenths units; preserve its missing sentinel as null."""
    if raw_value is None or raw_value == -9999:
        return None
    return raw_value / 10.0 if element in {"TMAX", "TMIN", "PRCP"} else float(raw_value)


def sample_ranges(total_size: int, sample_size: int, segments: int) -> list[tuple[int, int]]:
    """Return deterministic, non-overlapping ranges spread across an object."""
    if total_size <= 0:
        return []
    sample_size = max(1, min(sample_size, total_size))
    if segments <= 1 or total_size <= sample_size:
        return [(0, total_size - 1)]
    last_start = total_size - sample_size
    starts = [round(i * last_start / (segments - 1)) for i in range(segments)]
    result = []
    previous_end = -1
    for start in starts:
        end = min(total_size - 1, start + sample_size - 1)
        if start > previous_end:
            result.append((start, end))
            previous_end = end
    return result


def complete_lines_from_range(
    payload: bytes, range_start: int, range_end: int, total_size: int
) -> list[str]:
    """Remove leading/trailing partial lines introduced by HTTP range sampling."""
    if not payload:
        return []
    lines = payload.decode("utf-8", errors="replace").splitlines()
    if range_start > 0 and lines:
        lines = lines[1:]
    ends_at_eof = range_end >= total_size - 1
    if not ends_at_eof and payload[-1:] not in (b"\n", b"\r") and lines:
        lines = lines[:-1]
    return lines


def _get_sample_text(s3: Any, bucket: str, key: str, start: int, end: int, total: int) -> str:
    response = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={start}-{end}")
    payload = response["Body"].read()
    if key.endswith(".gz"):
        if start != 0:
            return ""
        decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
        decoded = decoder.decompress(payload).decode("utf-8", errors="replace")
        if decoded and not decoded.endswith("\\n"):
            decoded = decoded.rsplit("\\n", 1)[0]
        return decoded
    return "\n".join(complete_lines_from_range(payload, start, end, total))


def profile_year(s3: Any, year: int, sample_size: int, segments: int) -> dict[str, Any]:
    source = find_year_object(s3, year, bucket=SOURCE_BUCKET)
    if source.is_gzip:
        ranges = [(0, min(source.size_bytes, sample_size) - 1)]
    else:
        ranges = sample_ranges(source.size_bytes, sample_size, segments)

    element_counts: Counter[str] = Counter()
    quality_counts: Counter[str] = Counter()
    station_ids: set[str] = set()
    dates: list[str] = []
    values: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"count": 0, "min": None, "max": None, "sum": 0.0, "negative": 0}
    )
    keys: set[tuple[str, str, str]] = set()
    duplicates = missing_sentinel = blank_values = malformed = rows_seen = sampled_bytes = 0
    range_summary = []

    for start, end in ranges:
        text = _get_sample_text(s3, source.bucket, source.key, start, end, source.size_bytes)
        sampled_bytes += end - start + 1
        range_summary.append({"start": start, "end": end, "bytes": end - start + 1})
        for row in csv.reader(io.StringIO(text)):
            if not row or all(not field.strip() for field in row):
                continue
            try:
                item = parse_observation_row(row)
            except (ValueError, IndexError, csv.Error):
                malformed += 1
                continue
            rows_seen += 1
            station_id = item["station_id"]
            date_text = item["observation_date"].isoformat()
            element = item["element"]
            station_ids.add(station_id)
            dates.append(date_text)
            element_counts[element] += 1
            quality_counts[item["q_flag"] or "(blank)"] += 1

            dedupe_key = (station_id, date_text, element)
            if dedupe_key in keys:
                duplicates += 1
            else:
                keys.add(dedupe_key)

            raw = item["data_value"]
            if raw is None:
                blank_values += 1
            elif raw == -9999:
                missing_sentinel += 1

            if element in CORE_ELEMENTS:
                value = convert_measurement(element, raw)
                if value is not None:
                    stat = values[element]
                    stat["count"] += 1
                    stat["sum"] += value
                    stat["min"] = value if stat["min"] is None else min(stat["min"], value)
                    stat["max"] = value if stat["max"] is None else max(stat["max"], value)
                    if value < 0:
                        stat["negative"] += 1

    measurement_stats = {}
    for element, stat in sorted(values.items()):
        measurement_stats[element] = {
            "count": stat["count"],
            "min": stat["min"],
            "mean": round(stat["sum"] / stat["count"], 3) if stat["count"] else None,
            "max": stat["max"],
            "negative_count": stat["negative"],
        }
    flagged = rows_seen - quality_counts.get("(blank)", 0)
    return {
        "year": year,
        "source": {
            "bucket": source.bucket,
            "key": source.key,
            "uri": f"s3://{source.bucket}/{source.key}",
            "size_bytes": source.size_bytes,
            "etag": source.etag,
            "last_modified": source.last_modified,
            "gzip": source.is_gzip,
        },
        "sampling": {
            "method": "gzip_prefix" if source.is_gzip else "spread_byte_ranges",
            "ranges": range_summary,
            "sampled_bytes": sampled_bytes,
            "sampled_rows": rows_seen,
            "malformed_rows": malformed,
        },
        "date_min": min(dates) if dates else None,
        "date_max": max(dates) if dates else None,
        "sampled_distinct_stations": len(station_ids),
        "element_counts": dict(element_counts.most_common()),
        "quality_flag_counts": dict(quality_counts.most_common()),
        "flagged_quality_rows": flagged,
        "flagged_quality_rate": round(flagged / rows_seen, 4) if rows_seen else None,
        "missing_sentinel_count": missing_sentinel,
        "blank_data_value_count": blank_values,
        "duplicate_sample_rows": duplicates,
        "measurement_stats": measurement_stats,
    }


def profile_stations(s3: Any) -> dict[str, Any]:
    """Stream the complete fixed-width station metadata object."""
    source = find_metadata_object(s3, "stations", bucket=SOURCE_BUCKET)
    body = s3.get_object(Bucket=source.bucket, Key=source.key)["Body"]
    station_ids: set[str] = set()
    countries: Counter[str] = Counter()
    invalid_coordinates = duplicate_ids = station_rows = 0
    for raw_line in body.iter_lines():
        line = raw_line.decode("ascii", errors="replace")
        if len(line) < 71:
            continue
        station_id = line[0:11].strip()
        if not station_id:
            continue
        station_rows += 1
        if station_id in station_ids:
            duplicate_ids += 1
        station_ids.add(station_id)
        countries[station_id[:2]] += 1
        try:
            lat, lon = float(line[12:20].strip()), float(line[21:30].strip())
            if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                invalid_coordinates += 1
        except ValueError:
            invalid_coordinates += 1
    return {
        "source_uri": f"s3://{source.bucket}/{source.key}",
        "file_size_bytes": source.size_bytes,
        "station_rows": station_rows,
        "distinct_station_ids": len(station_ids),
        "duplicate_station_ids": duplicate_ids,
        "invalid_or_missing_coordinates": invalid_coordinates,
        "country_code_count": len(countries),
        "top_country_codes_by_station_count": dict(countries.most_common(10)),
    }


def build_markdown(report: dict[str, Any]) -> str:
    lines = [
        "# NOAA GHCN-D Data Profile",
        "",
        f"Generated at {report['generated_at']} using read-only public S3 sampling. This is a sample profile, not a full-table census.",
        "",
        "## Source verification",
        "",
        "| Year | Object | Size (GB) | Sample rows | Sample stations | Sample date range |",
        "|---:|---|---:|---:|---:|---|",
    ]
    for item in report["years"]:
        source = item["source"]
        lines.append(
            f"| {item['year']} | {source['key']} | {source['size_bytes'] / 1_000_000_000:.3f} | "
            f"{item['sampling']['sampled_rows']:,} | {item['sampled_distinct_stations']:,} | "
            f"{item['date_min']} to {item['date_max']} |"
        )
    for item in report["years"]:
        lines.extend([
            "",
            f"## Observation sample: {item['year']}",
            "",
            f"- Method: {item['sampling']['method']}; requested {item['sampling']['sampled_bytes']:,} bytes.",
            f"- Parsed rows: {item['sampling']['sampled_rows']:,}; malformed rows: {item['sampling']['malformed_rows']:,}.",
            f"- Quality-flagged rows: {item['flagged_quality_rows']:,} ({(item['flagged_quality_rate'] or 0) * 100:.2f}%).",
            f"- Missing sentinel values (-9999): {item['missing_sentinel_count']:,}; blank values: {item['blank_data_value_count']:,}.",
            f"- Duplicate station/date/element keys within the sample: {item['duplicate_sample_rows']:,}.",
            f"- Element distribution: {json.dumps(item['element_counts'], sort_keys=True)}.",
            f"- Quality flag distribution: {json.dumps(item['quality_flag_counts'], sort_keys=True)}.",
            "",
            "| Element | Valid values | Min | Mean | Max | Negative values |",
            "|---|---:|---:|---:|---:|---:|",
        ])
        for element, stat in item["measurement_stats"].items():
            lines.append(
                f"| {element} | {stat['count']:,} | {stat['min']} | {stat['mean']} | "
                f"{stat['max']} | {stat['negative_count']:,} |"
            )
    station = report["stations"]
    lines.extend([
        "",
        "## Station metadata",
        "",
        f"- Station rows: {station['station_rows']:,}.",
        f"- Distinct station IDs: {station['distinct_station_ids']:,}.",
        f"- Duplicate station IDs: {station['duplicate_station_ids']:,}.",
        f"- Missing or invalid coordinates: {station['invalid_or_missing_coordinates']:,}.",
        f"- Country codes represented: {station['country_code_count']:,}.",
        f"- Top country-code counts: {json.dumps(station['top_country_codes_by_station_count'], sort_keys=True)}.",
        "",
        "## Interpretation and caveats",
        "",
        "- Uncompressed CSV files are sampled using byte ranges spread from the beginning to the end of each annual object; this is not a full observation census.",
        "- Gzip files are sampled from a bounded prefix because ordinary gzip streams are not randomly seekable.",
        "- Observation distributions, distinct station counts and date ranges are sample-based. The station metadata file is streamed in full.",
        "- Nonblank NOAA quality flags are retained as a quality signal; validate NOAA's QA definitions before applying a quarantine policy.",
        "- TMAX, TMIN and PRCP are stored in tenths of their units. SNOW and SNWD are in millimetres.",
        "- S3 ETags are source-change indicators and are not assumed to be MD5 checksums; ingestion separately computes SHA-256.",
        "",
        "## Reproduce",
        "",
        "Run: python scripts/profile_noaa_sample.py 2024 2025 2026 --sample-mb 1 --segments 5 --output-dir artifacts/noaa-profile",
        "",
    ])
    return "\n".join(lines)


def run_profile(years: list[int], sample_mb: int, segments: int, region: str) -> dict[str, Any]:
    s3 = public_s3_client(region)
    return {
        "generated_at": datetime.utcnow().replace(microsecond=0).isoformat() + "Z",
        "source_bucket": SOURCE_BUCKET,
        "sample_size_mb_per_segment": sample_mb,
        "requested_segments_per_year": segments,
        "years": [
            profile_year(s3, year, sample_mb * 1024 * 1024, segments) for year in years
        ],
        "stations": profile_stations(s3),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("years", nargs="+", type=int)
    parser.add_argument("--sample-mb", type=int, default=1)
    parser.add_argument("--segments", type=int, default=5)
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--output-dir", default="artifacts/noaa-profile")
    args = parser.parse_args()
    if args.sample_mb <= 0 or args.segments <= 0:
        parser.error("--sample-mb and --segments must be positive")
    result = run_profile(args.years, args.sample_mb, args.segments, args.region)
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)
    json_path = output / "data_profile.json"
    markdown_path = output / "data_profile.md"
    json_path.write_text(json.dumps(result, indent=2, sort_keys=True), encoding="utf-8")
    markdown = build_markdown(result)
    markdown_path.write_text(markdown, encoding="utf-8")
    print(markdown)
    print(f"\nWrote: {json_path}\nWrote: {markdown_path}")


if __name__ == "__main__":
    main()
