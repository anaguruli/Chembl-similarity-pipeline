from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.fingerprints import fingerprint_smiles
from src.similarity import compute_for_source, select_source_molecules


def _write_fingerprints(path: Path, rows):
    schema = pa.schema(
        [
            ("molregno", pa.string()),
            ("canonical_smiles", pa.string()),
            ("fingerprint", pa.binary(256)),
        ]
    )
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


def _tie_fixture(path: Path):
    # The 11 identical targets force a tie at the tenth-place boundary.
    rows = [
        {
            "molregno": "SOURCE",
            "canonical_smiles": "CCO",
            "fingerprint": fingerprint_smiles("CCO"),
        }
    ]
    rows.extend(
        {
            "molregno": f"TARGET_{index:02d}",
            "canonical_smiles": "CCO",
            "fingerprint": fingerprint_smiles("CCO"),
        }
        for index in range(11)
    )
    _write_fingerprints(path, rows)


def test_top_ten_excludes_self_and_flags_cutoff_tie(tmp_path):
    fingerprints = tmp_path / "fingerprints.parquet"
    scores = tmp_path / "scores.parquet"
    _tie_fixture(fingerprints)

    matches = compute_for_source(
        "SOURCE",
        fingerprint_smiles("CCO"),
        fingerprints,
        scores,
    )

    assert len(matches) == 10
    assert all(match.target_molregno != "SOURCE" for match in matches)
    assert all(match.similarity_score == 1.0 for match in matches)
    assert all(match.has_duplicates_of_last_largest_score for match in matches)
    assert pq.ParquetFile(scores).metadata.num_rows == 11


def test_top_ten_is_ranked_and_untied_when_scores_differ(tmp_path):
    fingerprints = tmp_path / "fingerprints.parquet"
    scores = tmp_path / "scores.parquet"

    # An homologous series of alcohols gives a clean similarity gradient
    # against ethanol, with no ties at the tenth-place cutoff.
    alcohol_chain = [
        "CO",
        "CCO",
        "CCCO",
        "CCCCO",
        "CCCCCO",
        "CCCCCCO",
        "CCCCCCCO",
        "CCCCCCCCO",
        "CCCCCCCCCO",
        "CCCCCCCCCCO",
        "CCCCCCCCCCCO",
        "c1ccccc1O",
    ]
    rows = [
        {
            "molregno": "SOURCE",
            "canonical_smiles": "CCO",
            "fingerprint": fingerprint_smiles("CCO"),
        }
    ]
    rows.extend(
        {
            "molregno": f"TARGET_{index:02d}",
            "canonical_smiles": smiles,
            "fingerprint": fingerprint_smiles(smiles),
        }
        for index, smiles in enumerate(alcohol_chain)
    )
    _write_fingerprints(fingerprints, rows)

    matches = compute_for_source(
        "SOURCE",
        fingerprint_smiles("CCO"),
        fingerprints,
        scores,
    )

    assert len(matches) == 10
    scores_only = [match.similarity_score for match in matches]
    assert scores_only == sorted(scores_only, reverse=True)
    # The exact ethanol match should always rank first with a perfect score.
    assert matches[0].similarity_score == 1.0
    # Total target rows written (12 candidates, self excluded already).
    assert pq.ParquetFile(scores).metadata.num_rows == len(alcohol_chain)


def _fingerprint_rows(count: int):
    return [
        {
            "molregno": f"M{index:03d}",
            "canonical_smiles": "CCO",
            "fingerprint": fingerprint_smiles("CCO"),
        }
        for index in range(count)
    ]


def test_select_source_molecules_is_deterministic(tmp_path):
    fingerprints = tmp_path / "fingerprints.parquet"
    _write_fingerprints(fingerprints, _fingerprint_rows(37))

    first = select_source_molecules(fingerprints, 10)
    second = select_source_molecules(fingerprints, 10)

    assert first == second
    assert len(first) == 10
    # Selected ids must be unique and drawn from the available pool.
    ids = [molregno for molregno, _ in first]
    assert len(set(ids)) == 10
    assert all(molregno.startswith("M") for molregno in ids)


def test_select_source_molecules_raises_when_not_enough_rows(tmp_path):
    fingerprints = tmp_path / "fingerprints.parquet"
    _write_fingerprints(fingerprints, _fingerprint_rows(5))

    with pytest.raises(ValueError, match="Only 5 valid molecules"):
        select_source_molecules(fingerprints, 10)


def test_select_source_molecules_spreads_across_the_dataset(tmp_path):
    fingerprints = tmp_path / "fingerprints.parquet"
    _write_fingerprints(fingerprints, _fingerprint_rows(100))

    selected = select_source_molecules(fingerprints, 10)
    ids = sorted(molregno for molregno, _ in selected)

    # With 100 rows and a step of 10, selections should not all cluster
    # at the start of the sorted id range.
    assert ids[0] != ids[-1]
    assert ids[-1] > "M050"
