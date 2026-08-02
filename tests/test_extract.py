from pathlib import Path

import pyarrow.parquet as pq
import pytest

import src.extract as extract
from src.config import Settings
from src.extract import (
    TABLE_COLUMNS,
    extract_to_parquet,
    iter_molecules,
    split_molecule,
    upload_bronze,
)


def test_nested_molecule_is_split_into_required_tables():
    record = {
        "molecule_chembl_id": "CHEMBL25",
        "molecule_type": "Small molecule",
        "molecule_properties": {
            "mw_freebase": "180.16",
            "alogp": "1.31",
            "psa": "63.60",
            "cx_logp": "1.24",
            "molecular_species": "NEUTRAL",
            "full_mwt": "180.16",
            "aromatic_rings": 1,
            "heavy_atoms": 13,
        },
        "molecule_structures": {"canonical_smiles": "CC(=O)Oc1ccccc1C(=O)O"},
    }
    tables = split_molecule(record)
    assert set(tables) == {
        "chembl_id_lookup",
        "molecule_dictionary",
        "compound_properties",
        "compound_structures",
    }
    assert tables["molecule_dictionary"]["chembl_id"] == "CHEMBL25"
    assert tables["compound_properties"]["heavy_atoms"] == 13
    assert "canonical_smiles" in tables["compound_structures"]


def test_split_molecule_tolerates_missing_nested_sections():
    record = {"molecule_chembl_id": "CHEMBL1"}
    tables = split_molecule(record)
    assert tables["compound_structures"] == {
        "molregno": "CHEMBL1",
        "canonical_smiles": None,
    }
    assert tables["compound_properties"]["mw_freebase"] is None
    assert tables["chembl_id_lookup"]["entity_type"] == "COMPOUND"
    assert tables["chembl_id_lookup"]["status"] == "ACTIVE"


def _molecule(chembl_id: str) -> dict:
    return {
        "molecule_chembl_id": chembl_id,
        "molecule_type": "Small molecule",
        "molecule_properties": {"alogp": "1.0"},
        "molecule_structures": {"canonical_smiles": "CCO"},
    }


def test_iter_molecules_follows_pagination_in_full_mode(monkeypatch):
    pages = [
        {
            "molecules": [_molecule("CHEMBL1"), _molecule("CHEMBL2")],
            "page_meta": {"next": "/chembl/api/data/molecule.json?offset=2"},
        },
        {
            "molecules": [_molecule("CHEMBL3")],
            "page_meta": {"next": None},
        },
    ]

    def fake_request_page(session, url, params, timeout=120):
        return pages.pop(0)

    monkeypatch.setattr(extract, "_request_page", fake_request_page)
    monkeypatch.setenv("PIPELINE_MODE", "full")
    settings = Settings()

    molecules = list(iter_molecules(settings))
    ids = [molecule["molecule_chembl_id"] for molecule in molecules]
    assert ids == ["CHEMBL1", "CHEMBL2", "CHEMBL3"]


def test_iter_molecules_truncates_at_sample_limit(monkeypatch):
    pages = [
        {
            "molecules": [_molecule(f"CHEMBL{i}") for i in range(3)],
            "page_meta": {"next": "/next-page"},
        },
        {
            "molecules": [_molecule(f"CHEMBL{i}") for i in range(3, 6)],
            "page_meta": {"next": "/still-more"},
        },
    ]

    def fake_request_page(session, url, params, timeout=120):
        return pages.pop(0)

    monkeypatch.setattr(extract, "_request_page", fake_request_page)
    monkeypatch.setenv("PIPELINE_MODE", "sample")
    monkeypatch.setenv("CHEMBL_SAMPLE_LIMIT", "4")
    settings = Settings()

    molecules = list(iter_molecules(settings))
    assert len(molecules) == 4
    # The second page should never have been requested beyond what's needed.
    assert pages == []


def test_extract_to_parquet_writes_all_required_tables(monkeypatch, tmp_path):
    records = [_molecule(f"CHEMBL{i}") for i in range(5)]
    monkeypatch.setattr(extract, "iter_molecules", lambda settings: iter(records))
    monkeypatch.setenv("CHEMBL_PAGE_SIZE", "2")  # force multiple flushes
    settings = Settings()

    paths = extract_to_parquet(settings, tmp_path)

    assert set(paths) == set(TABLE_COLUMNS)
    for table, path in paths.items():
        assert path.exists()
        table_data = pq.read_table(path)
        assert table_data.num_rows == 5
        assert table_data.schema.names == TABLE_COLUMNS[table]


def test_extract_to_parquet_raises_when_no_molecules(monkeypatch, tmp_path):
    monkeypatch.setattr(extract, "iter_molecules", lambda settings: iter([]))
    settings = Settings()
    with pytest.raises(RuntimeError, match="No data produced"):
        extract_to_parquet(settings, tmp_path)


def test_upload_bronze_uses_the_bronze_prefix_for_every_table(monkeypatch, tmp_path):
    uploaded = {}

    def fake_upload_file(settings, path, relative_path):
        uploaded[relative_path] = path
        return f"s3://bucket/{relative_path}"

    monkeypatch.setattr(extract, "upload_file", fake_upload_file)
    settings = Settings()
    paths = {
        table: tmp_path / f"{table}.parquet" for table in TABLE_COLUMNS
    }
    for path in paths.values():
        path.write_bytes(b"")

    result = upload_bronze(settings, paths)

    assert set(uploaded) == {
        f"bronze/chembl/{table}.parquet" for table in TABLE_COLUMNS
    }
    assert all(value.startswith("s3://bucket/bronze/chembl/") for value in result.values())
