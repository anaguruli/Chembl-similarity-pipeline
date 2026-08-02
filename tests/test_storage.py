import io
import json

import src.storage as storage
from src.config import Settings
from src.storage import (
    download_file,
    key,
    read_json,
    temporary_directory,
    upload_file,
    upload_json,
)


class _FakeS3Client:
    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.calls: list[tuple] = []

    def upload_file(self, filename, bucket, object_key):
        self.calls.append(("upload_file", filename, bucket, object_key))
        with open(filename, "rb") as handle:
            self.objects[object_key] = handle.read()

    def download_file(self, bucket, object_key, filename):
        self.calls.append(("download_file", bucket, object_key, filename))
        with open(filename, "wb") as handle:
            handle.write(self.objects[object_key])

    def get_object(self, Bucket, Key):
        self.calls.append(("get_object", Bucket, Key))
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType):
        self.calls.append(("put_object", Bucket, Key, ContentType))
        self.objects[Key] = Body


def test_key_joins_prefix_and_relative_path(monkeypatch):
    monkeypatch.setenv("S3_PREFIX", "final_task/guruli_ana")
    settings = Settings()
    assert key(settings, "bronze/chembl/molecule_dictionary.parquet") == (
        "final_task/guruli_ana/bronze/chembl/molecule_dictionary.parquet"
    )


def test_key_strips_a_leading_slash_on_the_relative_path(monkeypatch):
    monkeypatch.setenv("S3_PREFIX", "final_task/guruli_ana")
    settings = Settings()
    assert key(settings, "/gold/top_10_similarities.json") == (
        "final_task/guruli_ana/gold/top_10_similarities.json"
    )


def test_upload_and_download_file_round_trip(monkeypatch, tmp_path):
    fake_client = _FakeS3Client()
    monkeypatch.setattr(storage, "s3_client", lambda settings: fake_client)
    settings = Settings()

    source = tmp_path / "source.parquet"
    source.write_bytes(b"parquet-bytes")

    location = upload_file(settings, source, "bronze/chembl/molecule_dictionary.parquet")
    assert location == (
        f"s3://{settings.s3_bucket}/{settings.s3_prefix}/"
        "bronze/chembl/molecule_dictionary.parquet"
    )

    destination = tmp_path / "downloaded" / "molecule_dictionary.parquet"
    result_path = download_file(
        settings, "bronze/chembl/molecule_dictionary.parquet", destination
    )
    assert result_path == destination
    assert destination.read_bytes() == b"parquet-bytes"


def test_upload_json_then_read_json_round_trips(monkeypatch):
    fake_client = _FakeS3Client()
    monkeypatch.setattr(storage, "s3_client", lambda settings: fake_client)
    settings = Settings()

    payload = {"sources": 100, "facts": 1000, "status": "passed"}
    upload_json(settings, payload, "gold/quality_report.json")

    stored_key = key(settings, "gold/quality_report.json")
    assert json.loads(fake_client.objects[stored_key]) == payload

    assert read_json(settings, "gold/quality_report.json") == payload


def test_upload_json_uses_the_correct_content_type(monkeypatch):
    fake_client = _FakeS3Client()
    monkeypatch.setattr(storage, "s3_client", lambda settings: fake_client)
    settings = Settings()

    upload_json(settings, {"a": 1}, "gold/quality_report.json")

    put_calls = [call for call in fake_client.calls if call[0] == "put_object"]
    assert put_calls[0][3] == "application/json"


def test_temporary_directory_is_created_and_cleaned_up():
    captured_path = None
    with temporary_directory() as directory:
        captured_path = directory
        assert directory.exists()
        (directory / "scratch.txt").write_text("data")

    assert not captured_path.exists()
