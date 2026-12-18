# NOAA GHCN-D data dictionary

## Daily observation file

Each observation row is comma-delimited and has eight fields:

| Field | Meaning | Notes |
|---|---|---|
| `ID` | 11-character station identifier | The first two characters are the country code. |
| `DATE` | Observation date | `YYYYMMDD`. |
| `ELEMENT` | Weather element | Core scope: `TMAX`, `TMIN`, `PRCP`, `SNOW`, `SNWD`. |
| `DATA_VALUE` | Integer measurement | `-9999` is the missing-value sentinel. |
| `M_FLAG` | Measurement flag | A blank value is common; `T` can indicate trace precipitation/snow. |
| `Q_FLAG` | Quality flag | Blank means the value did not fail NOAA's listed QA checks; nonblank values are quarantined by this project. |
| `S_FLAG` | Source flag | Describes the source of the reported observation. |
| `OBS_TIME` | Observation time | `HHMM`, when supplied. |

## Units used by this project

| Element | Raw unit | Silver value |
|---|---|---|
| `TMAX` | Tenths of °C | Divide by 10; °C |
| `TMIN` | Tenths of °C | Divide by 10; °C |
| `PRCP` | Tenths of mm | Divide by 10; mm |
| `SNOW` | mm | Keep as mm |
| `SNWD` | mm | Keep as mm |

The project preserves `data_value_int` in Silver for traceability and stores the converted `value` for analytics. A value of `-9999` becomes SQL NULL.

## Station metadata

`ghcnd-stations.txt` is fixed-width. The parser uses these one-based column positions:

| Field | Columns | Width |
|---|---:|---:|
| Station ID | 1–11 | 11 |
| Latitude | 13–20 | 8 |
| Longitude | 22–30 | 9 |
| Elevation | 32–37 | 6 |
| State/province | 39–40 | 2 |
| Station name | 42–71 | 30 |
| GSN flag | 73–75 | 3 |
| HCN/CRN flag | 77–79 | 3 |
| WMO ID | 81–85 | 5 |

## Country metadata

`ghcnd-countries.txt` is parsed as a two-character code followed by a country name. The parser trims fixed-width whitespace.

## Quality policy implemented here

- Nonblank NOAA `Q_FLAG`: quarantine.
- Malformed date, invalid station ID, unsupported core element, unknown station: quarantine.
- `-9999`: convert to NULL, retain the row if other checks pass.
- Implausible values (TMAX/TMIN outside -90 to 60 °C; negative PRCP/SNOW/SNWD): quarantine.
- Same-station/day TMAX below TMIN: quarantine the two relevant temperature rows; unrelated precipitation/snow rows remain eligible.
- Duplicate station/date/element: keep the latest ingested record.
- A refreshed annual file with a deduplicated row count more than 30% below the prior Silver count for that year fails before the Iceberg MERGE. The threshold is configured in Terraform as `ROW_COUNT_DROP_FRACTION`.

These are project-level rules, not a replacement for NOAA's complete quality assurance methodology. The temperature and precipitation bounds are explicit screening heuristics and should be documented as such.
