"""All-vs-selected Tanimoto similarity computation."""

from __future__ import annotations

import heapq
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from rdkit import DataStructs

from src.fingerprints import binary_to_fingerprint


@dataclass(frozen=True)
class Match:
    source_molregno: str
    target_molregno: str
    similarity_score: float
    has_duplicates_of_last_largest_score: bool = False


def select_source_molecules(
    fingerprint_path: Path, count: int
) -> list[tuple[str, bytes]]:
    """Select a deterministic, reproducible set of source molecules."""
    table = pq.read_table(fingerprint_path, columns=["molregno", "fingerprint"])
    rows = table.to_pylist()
    if len(rows) < count:
        raise ValueError(f"Only {len(rows)} valid molecules; need {count}")
    rows.sort(key=lambda row: row["molregno"])
    step = max(1, len(rows) // count)
    selected = rows[::step][:count]
    return [(row["molregno"], row["fingerprint"]) for row in selected]


def compute_for_source(
    source_id: str,
    source_binary: bytes,
    fingerprint_path: Path,
    output_path: Path,
    top_count: int = 10,
    batch_size: int = 100_000,
) -> list[Match]:
    """Write the full score table for one source and return its top matches.

    Self-comparison is excluded. Ties are resolved by target id, and every
    returned row is flagged when additional non-returned rows share the
    tenth-place score.
    """
    source_fp = binary_to_fingerprint(source_binary)
    schema = pa.schema(
        [
            ("source_molregno", pa.string()),
            ("target_molregno", pa.string()),
            ("similarity_score", pa.float32()),
        ]
    )
    writer = pq.ParquetWriter(output_path, schema, compression="zstd")
    best: list[tuple[float, str]] = []
    score_counts: dict[float, int] = {}
    try:
        parquet_file = pq.ParquetFile(fingerprint_path)
        for batch in parquet_file.iter_batches(
            batch_size=batch_size, columns=["molregno", "fingerprint"]
        ):
            rows = batch.to_pylist()
            targets = [
                (str(row["molregno"]), binary_to_fingerprint(row["fingerprint"]))
                for row in rows
                if str(row["molregno"]) != source_id
            ]
            scores = DataStructs.BulkTanimotoSimilarity(
                source_fp, [fingerprint for _, fingerprint in targets]
            )
            output_rows = []
            for (target_id, _), score in zip(targets, scores, strict=True):
                normalized_score = round(float(score), 8)
                score_counts[normalized_score] = (
                    score_counts.get(normalized_score, 0) + 1
                )
                candidate = (normalized_score, target_id)
                if len(best) < top_count:
                    heapq.heappush(best, candidate)
                elif candidate > best[0]:
                    heapq.heapreplace(best, candidate)
                output_rows.append(
                    {
                        "source_molregno": source_id,
                        "target_molregno": target_id,
                        "similarity_score": normalized_score,
                    }
                )
            if output_rows:
                writer.write_table(pa.Table.from_pylist(output_rows, schema=schema))
    finally:
        writer.close()

    ranked = sorted(best, key=lambda value: (-value[0], value[1]))
    cutoff_score = ranked[-1][0]
    has_cutoff_ties = score_counts[cutoff_score] > sum(
        score == cutoff_score for score, _ in ranked
    )
    return [
        Match(
            source_id,
            target,
            score,
            has_cutoff_ties and score == cutoff_score,
        )
        for score, target in ranked
    ]
