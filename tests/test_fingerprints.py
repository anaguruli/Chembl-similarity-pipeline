import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rdkit import DataStructs

from src.fingerprints import (
    N_BITS,
    binary_to_fingerprint,
    fingerprint_smiles,
    generate_fingerprint_file,
)


def test_morgan_fingerprint_has_2048_bits():
    fingerprint = fingerprint_smiles("CCO")
    assert fingerprint is not None
    assert len(fingerprint) == N_BITS // 8


def test_invalid_smiles_is_skipped():
    assert fingerprint_smiles("not valid smiles") is None


def test_different_molecules_produce_different_fingerprints():
    ethanol = fingerprint_smiles("CCO")
    benzene = fingerprint_smiles("c1ccccc1")
    assert ethanol != benzene


def test_identical_smiles_are_deterministic():
    first = fingerprint_smiles("CC(=O)Oc1ccccc1C(=O)O")
    second = fingerprint_smiles("CC(=O)Oc1ccccc1C(=O)O")
    assert first == second


def test_binary_to_fingerprint_round_trips():
    binary = fingerprint_smiles("CCO")
    restored = binary_to_fingerprint(binary)
    original = binary_to_fingerprint(binary)
    assert DataStructs.TanimotoSimilarity(original, restored) == 1.0


def _write_structures(path, rows):
    schema = pa.schema([("molregno", pa.string()), ("canonical_smiles", pa.string())])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


def test_generate_fingerprint_file_skips_invalid_and_missing_smiles(tmp_path):
    structures = tmp_path / "structures.parquet"
    output = tmp_path / "fingerprints.parquet"
    _write_structures(
        structures,
        [
            {"molregno": "1", "canonical_smiles": "CCO"},
            {"molregno": "2", "canonical_smiles": "not a smiles"},
            {"molregno": "3", "canonical_smiles": None},
            {"molregno": "4", "canonical_smiles": "c1ccccc1"},
        ],
    )

    statistics = generate_fingerprint_file(structures, output)

    assert statistics == {"valid": 2, "invalid": 2}
    result = pq.read_table(output)
    assert result.num_rows == 2
    assert result.schema.field("fingerprint").type == pa.binary(N_BITS // 8)
    assert set(result.column("molregno").to_pylist()) == {"1", "4"}


def test_generate_fingerprint_file_raises_when_nothing_is_valid(tmp_path):
    structures = tmp_path / "structures.parquet"
    output = tmp_path / "fingerprints.parquet"
    _write_structures(
        structures,
        [
            {"molregno": "1", "canonical_smiles": "not a smiles"},
            {"molregno": "2", "canonical_smiles": None},
        ],
    )

    with pytest.raises(ValueError, match="No valid compound structures"):
        generate_fingerprint_file(structures, output)


def test_generate_fingerprint_file_respects_batch_size(tmp_path):
    structures = tmp_path / "structures.parquet"
    output = tmp_path / "fingerprints.parquet"
    rows = [{"molregno": str(i), "canonical_smiles": "CCO"} for i in range(10)]
    _write_structures(structures, rows)

    statistics = generate_fingerprint_file(structures, output, batch_size=3)

    assert statistics == {"valid": 10, "invalid": 0}
    assert pq.read_table(output).num_rows == 10
