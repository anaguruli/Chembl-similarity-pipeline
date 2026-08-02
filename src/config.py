"""Central, validated configuration."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _positive_int(name: str, default: int) -> int:
    value = int(os.getenv(name, str(default)))
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


@dataclass(frozen=True)
class Settings:
    s3_bucket: str = field(
        default_factory=lambda: os.getenv("S3_BUCKET", "de-school-educational-data")
    )
    s3_prefix: str = field(
        default_factory=lambda: os.getenv("S3_PREFIX", "final_task/guruli_ana").strip(
            "/"
        )
    )
    s3_endpoint_url: str | None = field(
        default_factory=lambda: os.getenv("S3_ENDPOINT_URL") or None
    )
    aws_region: str = field(
        default_factory=lambda: os.getenv("AWS_DEFAULT_REGION", "eu-central-1")
    )
    dwh_host: str = field(default_factory=lambda: os.getenv("DWH_HOST", "dwh"))
    dwh_port: int = field(default_factory=lambda: int(os.getenv("DWH_PORT", "5432")))
    dwh_database: str = field(
        default_factory=lambda: os.getenv("DWH_DATABASE", "chembl")
    )
    dwh_user: str = field(default_factory=lambda: os.getenv("DWH_USER", "chembl"))
    dwh_password: str = field(
        default_factory=lambda: os.getenv("DWH_PASSWORD", "change_me")
    )
    mode: str = field(
        default_factory=lambda: os.getenv("PIPELINE_MODE", "sample").lower()
    )
    sample_limit: int = field(
        default_factory=lambda: _positive_int("CHEMBL_SAMPLE_LIMIT", 5000)
    )
    source_count: int = field(
        default_factory=lambda: _positive_int("SOURCE_MOLECULE_COUNT", 100)
    )
    page_size: int = field(
        default_factory=lambda: _positive_int("CHEMBL_PAGE_SIZE", 1000)
    )
    api_base: str = field(
        default_factory=lambda: os.getenv(
            "CHEMBL_API_BASE", "https://www.ebi.ac.uk/chembl/api/data"
        ).rstrip("/")
    )
    failure_webhook_url: str | None = field(
        default_factory=lambda: os.getenv("FAILURE_WEBHOOK_URL") or None
    )

    def __post_init__(self) -> None:
        if self.mode not in {"sample", "full"}:
            raise ValueError("PIPELINE_MODE must be 'sample' or 'full'")
        if not self.s3_prefix.startswith("final_task/"):
            raise ValueError("S3_PREFIX must start with final_task/")

    @property
    def dwh_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.dwh_user}:{self.dwh_password}"
            f"@{self.dwh_host}:{self.dwh_port}/{self.dwh_database}"
        )
