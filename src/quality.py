"""Pipeline quality gates."""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq
from sqlalchemy import text

from src.config import Settings
from src.database import engine
from src.extract import TABLE_COLUMNS


def validate_bronze(paths: dict[str, Path], minimum_rows: int) -> dict[str, int]:
    counts = {}
    for table, columns in TABLE_COLUMNS.items():
        parquet = pq.ParquetFile(paths[table])
        counts[table] = parquet.metadata.num_rows
        missing = set(columns) - set(parquet.schema_arrow.names)
        if missing:
            raise ValueError(f"{table} is missing columns: {sorted(missing)}")
        if counts[table] < minimum_rows:
            raise ValueError(
                f"{table} has {counts[table]} rows; expected at least {minimum_rows}"
            )
    return counts


def validate_gold(settings: Settings, expected_sources: int) -> dict[str, int]:
    with engine(settings).connect() as connection:
        source_count = connection.execute(
            text(
                "SELECT COUNT(DISTINCT source_molecule_key) "
                "FROM gold.fact_molecule_similarity"
            )
        ).scalar_one()
        fact_count = connection.execute(
            text("SELECT COUNT(*) FROM gold.fact_molecule_similarity")
        ).scalar_one()
        invalid_count = connection.execute(
            text(
                "SELECT COUNT(*) FROM gold.fact_molecule_similarity "
                "WHERE similarity_score NOT BETWEEN 0 AND 1 "
                "OR source_molecule_key = target_molecule_key"
            )
        ).scalar_one()
    if source_count != expected_sources:
        raise ValueError(f"Expected {expected_sources} sources, got {source_count}")
    if fact_count != expected_sources * 10:
        raise ValueError(f"Expected {expected_sources * 10} facts, got {fact_count}")
    if invalid_count:
        raise ValueError(f"Found {invalid_count} invalid similarity facts")
    return {"sources": source_count, "facts": fact_count}
