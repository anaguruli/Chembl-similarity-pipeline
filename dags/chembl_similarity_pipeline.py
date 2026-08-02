"""Airflow DAG for the complete ChEMBL top-10 similarity workflow."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, get_current_context, task

from src.notifications import notify_failure

from src.config import Settings
from src.database import apply_migrations, load_gold, load_silver
from src.extract import extract_to_parquet, upload_bronze
from src.fingerprints import generate_fingerprint_file
from src.quality import validate_bronze, validate_gold
from src.similarity import Match, compute_for_source, select_source_molecules
from src.storage import (
    download_file,
    temporary_directory,
    upload_file,
    upload_json,
)

LOGGER = logging.getLogger(__name__)


DEFAULT_ARGS = {
    "owner": "ana_guruli",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=24),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="chembl_molecule_similarity",
    description="Ingest ChEMBL and build top-10 Morgan/Tanimoto similarity mart",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["chembl", "rdkit", "s3", "dwh"],
    params={
        "mode": "sample",
        "sample_limit": 5000,
        "source_count": 100,
    },
)
def chembl_similarity_dag():
    @task
    def migrate_database() -> None:
        apply_migrations(Settings(), Path("/opt/airflow/sql/migrations"))

    @task
    def ingest_chembl() -> dict[str, str]:
        settings = _settings_from_context()
        with temporary_directory() as directory:
            paths = extract_to_parquet(settings, directory)
            validate_bronze(
                paths,
                min(settings.sample_limit, 100) if settings.mode == "sample" else 100,
            )
            return upload_bronze(settings, paths)

    @task
    def load_silver_layer(_: dict[str, str]) -> None:
        settings = _settings_from_context()
        with temporary_directory() as directory:
            paths = {
                table: download_file(
                    settings,
                    f"bronze/chembl/{table}.parquet",
                    directory / f"{table}.parquet",
                )
                for table in (
                    "chembl_id_lookup",
                    "molecule_dictionary",
                    "compound_properties",
                    "compound_structures",
                )
            }
            load_silver(settings, paths)

    @task
    def fingerprint_compounds(_: dict[str, str]) -> str:
        settings = _settings_from_context()
        with temporary_directory() as directory:
            structures = download_file(
                settings,
                "bronze/chembl/compound_structures.parquet",
                directory / "compound_structures.parquet",
            )
            output = directory / "morgan_r2_2048.parquet"
            statistics = generate_fingerprint_file(structures, output)
            upload_json(settings, statistics, "silver/fingerprints/quality_report.json")
            return upload_file(
                settings, output, "silver/fingerprints/morgan_r2_2048.parquet"
            )

    @task
    def calculate_similarities(_: str) -> str:
        settings = _settings_from_context()
        with temporary_directory() as directory:
            fingerprints = download_file(
                settings,
                "silver/fingerprints/morgan_r2_2048.parquet",
                directory / "fingerprints.parquet",
            )
            sources = select_source_molecules(fingerprints, settings.source_count)
            all_matches: list[dict] = []
            for source_id, source_fingerprint in sources:
                output = directory / f"{source_id}.parquet"
                matches = compute_for_source(
                    source_id, source_fingerprint, fingerprints, output
                )
                upload_file(
                    settings,
                    output,
                    f"silver/similarities/source_chembl_id={source_id}/scores.parquet",
                )
                all_matches.extend(
                    {
                        "source_molregno": match.source_molregno,
                        "target_molregno": match.target_molregno,
                        "similarity_score": match.similarity_score,
                        "has_duplicates_of_last_largest_score": (
                            match.has_duplicates_of_last_largest_score
                        ),
                    }
                    for match in matches
                )
            return upload_json(settings, all_matches, "gold/top_10_similarities.json")

    @task
    def build_data_mart(_: None, __: str) -> None:
        settings = _settings_from_context()
        from src.storage import read_json

        raw_matches = read_json(settings, "gold/top_10_similarities.json")
        matches = [Match(**row) for row in raw_matches]
        load_gold(settings, matches)

    @task
    def quality_gate(_: None) -> dict[str, int]:
        settings = _settings_from_context()
        results = validate_gold(settings, settings.source_count)
        upload_json(
            settings,
            {
                **results,
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "status": "passed",
            },
            "gold/quality_report.json",
        )
        return results

    migration = migrate_database()
    bronze = ingest_chembl()
    silver = load_silver_layer(bronze)
    migration >> silver
    fingerprints = fingerprint_compounds(bronze)
    similarities = calculate_similarities(fingerprints)
    mart = build_data_mart(silver, similarities)
    quality_gate(mart)


def _settings_from_context() -> Settings:
    context = get_current_context()
    params = context["params"]
    # Settings is immutable; environment remains the source for credentials.
    settings = Settings()
    object.__setattr__(settings, "mode", str(params.get("mode", settings.mode)))
    object.__setattr__(
        settings, "sample_limit", int(params.get("sample_limit", settings.sample_limit))
    )
    object.__setattr__(
        settings, "source_count", int(params.get("source_count", settings.source_count))
    )
    settings.__post_init__()
    return settings


chembl_similarity_dag()
