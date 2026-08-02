"""Fail-fast configuration and connectivity checks before an Airflow run."""

from __future__ import annotations

import sys

from sqlalchemy import text

from src.config import Settings
from src.database import engine
from src.storage import key, s3_client


def main() -> int:
    settings = Settings()
    print(f"Mode: {settings.mode}")
    print(f"S3 target: s3://{settings.s3_bucket}/{settings.s3_prefix}/")
    s3_client(settings).head_bucket(Bucket=settings.s3_bucket)
    print("S3 connection: OK")
    with engine(settings).connect() as connection:
        connection.execute(text("SELECT 1"))
    print("DWH connection: OK")
    print(f"Probe key: {key(settings, 'environment_check.json')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
