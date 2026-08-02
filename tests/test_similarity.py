from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from src.fingerprints import fingerprint_smiles
from src.similarity import compute_for_source


def _write_fingerprints(path: Path):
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
    schema = pa.schema(
        [
            ("molregno", pa.string()),
            ("canonical_smiles", pa.string()),
            ("fingerprint", pa.binary(256)),
        ]
    )
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


def test_top_ten_excludes_self_and_flags_cutoff_tie(tmp_path):
    fingerprints = tmp_path / "fingerprints.parquet"
    scores = tmp_path / "scores.parquet"
    _write_fingerprints(fingerprints)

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
