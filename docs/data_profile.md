# NOAA GHCN-D Data Profile

**Profile generated:** 2026-12-21 14:07:47 UTC  
**Source bucket:** noaa-ghcn-pds  
**Method:** Five 1 MiB byte-range samples from each uncompressed annual CSV; full streaming pass over station metadata.  
**Scope:** Sample profile, not a full observation-table census.

## Source objects verified

| Year | S3 object | Object size | Sampled rows | Distinct station IDs in sample | Sampled date span |
|---:|---|---:|---:|---:|---|
| 2024 | csv/by_year/2024.csv | 1,382,873,497 bytes (1.383 GB) | 145,507 | 33,022 | 2024-01-01 to 2024-12-31 |
| 2025 | csv/by_year/2025.csv | 1,313,076,182 bytes (1.313 GB) | 144,056 | 33,219 | 2025-01-01 to 2025-12-31 |
| 2026 | csv/by_year/2026.csv | 1,120,917,271 bytes (1.121 GB) | 147,197 | 28,771 | 2026-01-01 to 2026-12-19 |

The three annual source objects total approximately 3.817 GB. Profiling read 5 MiB from each annual file (15 MiB total) using five distributed ranges per file; it did not download the complete annual objects.

All three objects were found at the live prefix csv/by_year/YYYY.csv. The 2026 file contained observations through 2026-12-19 at the time of this run.

## Sample-level quality summary

| Year | Parsed sample rows | Nonblank Q-FLAG rows | Flagged share | Missing sentinel (-9999) | Blank values | Duplicate sample keys | Malformed sample rows |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2024 | 145,507 | 168 | 0.12% | 0 | 0 | 0 | 1 |
| 2025 | 144,056 | 242 | 0.17% | 0 | 0 | 0 | 1 |
| 2026 | 147,197 | 179 | 0.12% | 0 | 0 | 0 | 1 |
| **Total** | **436,760** | **589** | **0.13% weighted** | **0** | **0** | **0** | **3** |

The malformed-row counter records a row that the current parser could not parse within the sampled ranges. It does not establish that the full annual source contains malformed data. Investigate row samples/reasons before implementing any reject policy based solely on this count.

The zero missing-sentinel count is sample-specific. Keep the -9999-to-null handling in the full pipeline because this sentinel is part of the documented GHCN-D data format.

## Core measurement distributions

Values below are converted to their reporting units. TMAX and TMIN are degrees Celsius; PRCP, SNOW and SNWD are millimetres. These are summary statistics for the sampled rows only.

| Year | Element | Sample values | Minimum | Mean | Maximum |
|---:|---|---:|---:|---:|---:|
| 2024 | TMAX (°C) | 15,926 | -58.5 | 17.210 | 48.9 |
| 2024 | TMIN (°C) | 15,847 | -73.3 | 6.061 | 33.3 |
| 2024 | PRCP (mm) | 45,225 | 0.0 | 1.922 | 300.6 |
| 2024 | SNOW (mm) | 24,214 | 0.0 | 0.661 | 259.0 |
| 2024 | SNWD (mm) | 13,039 | -10.0 | 46.374 | 3,962.0 |
| 2025 | TMAX (°C) | 14,473 | -63.6 | 14.561 | 58.0 |
| 2025 | TMIN (°C) | 14,497 | -68.5 | 3.891 | 31.7 |
| 2025 | PRCP (mm) | 49,046 | 0.0 | 3.268 | 233.7 |
| 2025 | SNOW (mm) | 27,359 | 0.0 | 1.814 | 559.0 |
| 2025 | SNWD (mm) | 13,630 | 0.0 | 64.841 | 4,293.0 |
| 2026 | TMAX (°C) | 13,433 | -66.2 | 17.491 | 48.1 |
| 2026 | TMIN (°C) | 13,426 | -75.0 | 6.019 | 35.6 |
| 2026 | PRCP (mm) | 50,157 | 0.0 | 1.927 | 186.2 |
| 2026 | SNOW (mm) | 30,510 | 0.0 | 2.282 | 417.0 |
| 2026 | SNWD (mm) | 12,704 | 0.0 | 43.823 | 4,040.0 |

Negative TMAX/TMIN values are valid cold-temperature observations and must not be treated as missing or invalid simply because they are negative. The 2024 sample also contained three SNWD values at -10 mm. Keep these as a profiling finding for review against NOAA's data dictionary and flags; do not introduce a blanket snow-depth rejection rule without validating the source semantics.

## Station metadata profile

The complete fixed-width ghcnd-stations.txt object was streamed.

| Check | Result |
|---|---:|
| File size | 11,441,526 bytes |
| Station rows | 133,041 |
| Distinct station IDs | 133,041 |
| Duplicate station IDs | 0 |
| Missing/out-of-range coordinates | 0 |
| Country codes represented | 218 |

Largest station-code groups in the source metadata:

| Country code | Station rows |
|---|---:|
| US | 78,570 |
| AS | 17,088 |
| CA | 9,906 |
| BR | 5,989 |
| MX | 5,249 |
| IN | 3,807 |
| SW | 1,721 |
| SF | 1,166 |
| RS | 1,123 |
| GM | 1,120 |

The station table is a full-file metadata count, unlike the sampled observation counts.

## Engineering decisions informed by profiling

1. Use csv/by_year/YYYY.csv as the first-choice source path for the selected years. Keep documented compressed and legacy paths as fallbacks.
2. Preserve the original 8-column observation shape and parse the annual data as one station/date/element observation per row.
3. Retain the core analytical elements TMAX, TMIN, PRCP, SNOW and SNWD; keep the source element code so unsupported elements can be excluded or modeled deliberately rather than silently misinterpreted.
4. Convert TMAX, TMIN and PRCP from tenths to degrees Celsius/millimetres. SNOW and SNWD are already millimetres.
5. Preserve NOAA Q-FLAG and S-FLAG values in Silver. The observed nonblank Q-FLAG share was approximately 0.12%–0.17% in these samples; confirm the full NOAA flag definitions before deciding whether each flagged row is quarantined or retained with a quality status.
6. Keep sentinel handling even though no -9999 values appeared in this sample.
7. Build station dimensions from the full fixed-width station metadata file and validate station-ID joins.
8. Avoid claims about climate trends from this three-year dataset window; dashboard labels should describe recent observed weather patterns.

## Reproduction

From the repository root, run:

    python scripts/profile_noaa_sample.py 2024 2025 2026 --sample-mb 1 --segments 5 --output-dir artifacts/noaa-profile

The JSON and Markdown outputs are uploaded by the GitHub Actions job named Verify live NOAA GHCN-D S3 paths as the artifact noaa-ghcn-d-data-profile.

## Provenance

Dataset: NOAA Global Historical Climatology Network Daily (GHCN-Daily), Version 3.  
AWS public source: https://noaa-ghcn-pds.s3.amazonaws.com/  
Dataset documentation: https://github.com/awslabs/open-data-docs/tree/main/docs/noaa/noaa-ghcn  
Dataset DOI: https://doi.org/10.7289/V5D21VHZ

These results describe a reproducible sample taken on 2026-12-21 UTC. Re-run the profiler to refresh the values when NOAA updates the annual objects.
