"""S3 and local temporary-file helpers."""

from __future__ import annotations

import json
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import boto3

from src.config import Settings


def s3_client(settings: Settings):
    return boto3.client(
        "s3",
        region_name=settings.aws_region,
        endpoint_url=settings.s3_endpoint_url,
    )


def key(settings: Settings, relative_path: str) -> str:
    return f"{settings.s3_prefix}/{relative_path.lstrip('/')}"


def upload_file(settings: Settings, path: Path, relative_path: str) -> str:
    object_key = key(settings, relative_path)
    s3_client(settings).upload_file(str(path), settings.s3_bucket, object_key)
    return f"s3://{settings.s3_bucket}/{object_key}"


def download_file(settings: Settings, relative_path: str, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    s3_client(settings).download_file(
        settings.s3_bucket, key(settings, relative_path), str(path)
    )
    return path


def read_json(settings: Settings, relative_path: str) -> dict | list:
    response = s3_client(settings).get_object(
        Bucket=settings.s3_bucket, Key=key(settings, relative_path)
    )
    return json.loads(response["Body"].read())


def upload_json(settings: Settings, value: dict, relative_path: str) -> str:
    object_key = key(settings, relative_path)
    s3_client(settings).put_object(
        Bucket=settings.s3_bucket,
        Key=object_key,
        Body=json.dumps(value, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    return f"s3://{settings.s3_bucket}/{object_key}"


@contextmanager
def temporary_directory() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="chembl_pipeline_") as directory:
        yield Path(directory)
