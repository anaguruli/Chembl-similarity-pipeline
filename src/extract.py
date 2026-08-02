"""Stream the ChEMBL molecule API into bronze Parquet datasets."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from src.config import Settings
from src.storage import upload_file

LOGGER = logging.getLogger(__name__)

TABLE_COLUMNS = {
    "chembl_id_lookup": [
        "chembl_id",
        "entity_id",
        "entity_type",
        "status",
    ],
    "molecule_dictionary": [
        "molregno",
        "chembl_id",
        "molecule_type",
        "molecular_species",
    ],
    "compound_properties": [
        "molregno",
        "mw_freebase",
        "alogp",
        "psa",
        "cx_logp",
        "full_mwt",
        "aromatic_rings",
        "heavy_atoms",
    ],
    "compound_structures": ["molregno", "canonical_smiles"],
}


def _request_page(
    session: requests.Session,
    url: str,
    params: dict | None,
    timeout: int = 120,
) -> dict:
    for attempt in range(5):
        try:
            response = session.get(url, params=params, timeout=timeout)
            response.raise_for_status()
            return response.json()
        except requests.RequestException:
            if attempt == 4:
                raise
            LOGGER.warning("ChEMBL request failed; retrying attempt %s", attempt + 2)
    raise RuntimeError("Unreachable")


def iter_molecules(settings: Settings) -> Iterator[dict]:
    """Yield molecule API objects without retaining the full dataset in memory."""
    url: str | None = f"{settings.api_base}/molecule.json"
    params: dict | None = {"limit": settings.page_size, "offset": 0}
    yielded = 0
    limit = settings.sample_limit if settings.mode == "sample" else None

    with requests.Session() as session:
        while url and (limit is None or yielded < limit):
            page = _request_page(session, url, params)
            molecules = page.get("molecules", [])
            if limit is not None:
                molecules = molecules[: limit - yielded]
            yield from molecules
            yielded += len(molecules)
            LOGGER.info("Fetched %s molecules", yielded)
            next_url = page.get("page_meta", {}).get("next")
            if next_url and next_url.startswith("/"):
                next_url = f"https://www.ebi.ac.uk{next_url}"
            url = next_url
            params = None


def split_molecule(record: dict) -> dict[str, dict]:
    """Map one nested REST record to the four required ChEMBL tables."""
    molregno = record.get("molecule_chembl_id")
    properties = record.get("molecule_properties") or {}
    structures = record.get("molecule_structures") or {}
    chembl_id = record.get("molecule_chembl_id")
    return {
        "chembl_id_lookup": {
            "chembl_id": chembl_id,
            "entity_id": molregno,
            "entity_type": "COMPOUND",
            "status": "ACTIVE",
        },
        "molecule_dictionary": {
            "molregno": molregno,
            "chembl_id": chembl_id,
            "molecule_type": record.get("molecule_type"),
            "molecular_species": properties.get("molecular_species"),
        },
        "compound_properties": {
            "molregno": molregno,
            "mw_freebase": properties.get("mw_freebase"),
            "alogp": properties.get("alogp"),
            "psa": properties.get("psa"),
            "cx_logp": properties.get("cx_logp"),
            "full_mwt": properties.get("full_mwt"),
            "aromatic_rings": properties.get("aromatic_rings"),
            "heavy_atoms": properties.get("heavy_atoms"),
        },
        "compound_structures": {
            "molregno": molregno,
            "canonical_smiles": structures.get("canonical_smiles"),
        },
    }


def _stringify(row: dict) -> dict:
    return {
        column: None if value is None else str(value) for column, value in row.items()
    }


def extract_to_parquet(settings: Settings, output_directory: Path) -> dict[str, Path]:
    """Write required logical tables as compressed Parquet files."""
    output_directory.mkdir(parents=True, exist_ok=True)
    paths = {table: output_directory / f"{table}.parquet" for table in TABLE_COLUMNS}
    writers: dict[str, pq.ParquetWriter] = {}
    buffers: dict[str, list[dict]] = {table: [] for table in TABLE_COLUMNS}

    def flush() -> None:
        for table, rows in buffers.items():
            if not rows:
                continue
            schema = pa.schema(
                [(column, pa.string()) for column in TABLE_COLUMNS[table]]
            )
            arrow_table = pa.Table.from_pylist(
                [_stringify(row) for row in rows], schema=schema
            )
            if table not in writers:
                writers[table] = pq.ParquetWriter(
                    paths[table], arrow_table.schema, compression="zstd"
                )
            writers[table].write_table(arrow_table)
            rows.clear()

    try:
        for index, molecule in enumerate(iter_molecules(settings), start=1):
            for table, row in split_molecule(molecule).items():
                buffers[table].append(row)
            if index % settings.page_size == 0:
                flush()
        flush()
    finally:
        for writer in writers.values():
            writer.close()

    missing = [table for table, path in paths.items() if not path.exists()]
    if missing:
        raise RuntimeError(f"No data produced for tables: {missing}")
    return paths


def upload_bronze(settings: Settings, paths: dict[str, Path]) -> dict[str, str]:
    return {
        table: upload_file(settings, path, f"bronze/chembl/{path.name}")
        for table, path in paths.items()
    }
