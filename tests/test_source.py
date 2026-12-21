from ingestion.source import YEAR_KEY_CANDIDATES, find_year_object


class FakeS3:
    def __init__(self, available_key):
        self.available_key = available_key
        self.calls = []

    def head_object(self, Bucket, Key):
        self.calls.append(Key)
        if Key != self.available_key:
            error = {"Error": {"Code": "404"}, "ResponseMetadata": {"HTTPStatusCode": 404}}
            from botocore.exceptions import ClientError
            raise ClientError(error, "HeadObject")
        from datetime import datetime, timezone
        return {
            "ETag": '"opaque-etag"',
            "LastModified": datetime(2026, 12, 18, tzinfo=timezone.utc),
            "ContentLength": 123,
        }


def test_year_object_resolves_current_by_year_csv_path():
    fake = FakeS3("csv/by_year/2025.csv")
    obj = find_year_object(fake, 2025)
    assert obj.key == "csv/by_year/2025.csv"
    assert obj.etag == "opaque-etag"
    assert obj.size_bytes == 123
    assert fake.calls == ["csv/by_year/2025.csv"]


def test_year_object_resolves_new_noaa_compressed_by_year_prefix():
    fake = FakeS3("csv.gz/by_year/2024.csv.gz")
    obj = find_year_object(fake, 2024)
    assert obj.key == "csv.gz/by_year/2024.csv.gz"
    assert obj.is_gzip is True
    assert fake.calls == [
        "csv/by_year/2024.csv",
        "csv.gz/by_year/2024.csv.gz",
    ]


def test_year_object_falls_back_to_legacy_compressed_layout():
    fake = FakeS3("csv.gz/2024.csv.gz")
    obj = find_year_object(fake, 2024)
    assert obj.key == "csv.gz/2024.csv.gz"
    assert obj.is_gzip is True
    assert fake.calls == [
        candidate.format(year=2024) for candidate in YEAR_KEY_CANDIDATES[:4]
    ]
