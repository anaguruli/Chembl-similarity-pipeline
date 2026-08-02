"""DWH migrations and idempotent silver/gold loading."""

from __future__ import annotations

import csv
import io
from pathlib import Path

import pyarrow.parquet as pq
from sqlalchemy import create_engine, text

from src.config import Settings
from src.extract import TABLE_COLUMNS
from src.similarity import Match


def engine(settings: Settings):
    return create_engine(settings.dwh_url, pool_pre_ping=True)


def apply_migrations(settings: Settings, migration_directory: Path) -> None:
    db = engine(settings)
    raw_connection = db.raw_connection()

    try:
        with raw_connection.cursor() as cursor:
            for path in sorted(migration_directory.glob("*.sql")):
                sql = path.read_text(encoding="utf-8")
                cursor.execute(sql)

        raw_connection.commit()

    except Exception:
        raw_connection.rollback()
        raise

    finally:
        raw_connection.close()


def _copy_rows(connection, table: str, columns: list[str], rows: list[dict]) -> None:
    if not rows:
        return
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerows([[row.get(column) for column in columns] for row in rows])
    buffer.seek(0)
    raw_connection = connection.connection.driver_connection
    with raw_connection.cursor() as cursor:
        cursor.copy_expert(
            f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH CSV",
            buffer,
        )


def load_silver(settings: Settings, paths: dict[str, Path]) -> None:
    """Replace silver tables atomically from the current bronze snapshot."""
    db = engine(settings)
    with db.begin() as connection:
        connection.execute(
            text(
                "TRUNCATE silver.compound_structures, "
                "silver.compound_properties, silver.molecule_dictionary, "
                "silver.chembl_id_lookup"
            )
        )
        for table in TABLE_COLUMNS:
            columns = TABLE_COLUMNS[table]
            for batch in pq.ParquetFile(paths[table]).iter_batches(batch_size=50_000):
                _copy_rows(
                    connection,
                    f"silver.{table}",
                    columns,
                    batch.to_pylist(),
                )


def load_gold(settings: Settings, matches: list[Match]) -> None:
    db = engine(settings)
    source_ids = {match.source_molregno for match in matches}
    target_ids = {match.target_molregno for match in matches}
    required_ids = source_ids | target_ids

    with db.begin() as connection:
        connection.execute(
            text(
                "TRUNCATE gold.fact_molecule_similarity, "
                "gold.dim_molecule RESTART IDENTITY"
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO gold.dim_molecule (
                    chembl_id, molecule_type, mw_freebase, alogp, psa, cx_logp,
                    molecular_species, full_mwt, aromatic_rings, heavy_atoms
                )
                SELECT
                    dictionary.chembl_id,
                    dictionary.molecule_type,
                    properties.mw_freebase,
                    properties.alogp,
                    properties.psa,
                    properties.cx_logp,
                    dictionary.molecular_species,
                    properties.full_mwt,
                    properties.aromatic_rings,
                    properties.heavy_atoms
                FROM silver.molecule_dictionary AS dictionary
                LEFT JOIN silver.compound_properties AS properties
                  ON properties.molregno = dictionary.molregno
                WHERE dictionary.molregno = ANY(:ids)
                ON CONFLICT (chembl_id) DO UPDATE SET
                    molecule_type = EXCLUDED.molecule_type,
                    mw_freebase = EXCLUDED.mw_freebase,
                    alogp = EXCLUDED.alogp,
                    psa = EXCLUDED.psa,
                    cx_logp = EXCLUDED.cx_logp,
                    molecular_species = EXCLUDED.molecular_species,
                    full_mwt = EXCLUDED.full_mwt,
                    aromatic_rings = EXCLUDED.aromatic_rings,
                    heavy_atoms = EXCLUDED.heavy_atoms
                """
            ),
            {"ids": list(required_ids)},
        )
        keys = dict(
            connection.execute(
                text(
                    """
                    SELECT dictionary.molregno, dimension.molecule_key
                    FROM silver.molecule_dictionary AS dictionary
                    JOIN gold.dim_molecule AS dimension
                      ON dimension.chembl_id = dictionary.chembl_id
                    WHERE dictionary.molregno = ANY(:ids)
                    """
                ),
                {"ids": list(required_ids)},
            ).all()
        )
        rows = [
            {
                "source_molecule_key": keys[match.source_molregno],
                "target_molecule_key": keys[match.target_molregno],
                "similarity_score": match.similarity_score,
                "has_duplicates_of_last_largest_score": (
                    match.has_duplicates_of_last_largest_score
                ),
            }
            for match in matches
        ]
        connection.execute(
            text(
                """
                INSERT INTO gold.fact_molecule_similarity (
                    source_molecule_key, target_molecule_key,
                    similarity_score, has_duplicates_of_last_largest_score
                ) VALUES (
                    :source_molecule_key, :target_molecule_key,
                    :similarity_score, :has_duplicates_of_last_largest_score
                )
                """
            ),
            rows,
        )
        connection.execute(text("SELECT presentation.refresh_similarity_pivot()"))
