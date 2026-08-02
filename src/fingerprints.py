"""Morgan fingerprint generation and serialization."""

from __future__ import annotations

import logging
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from rdkit import Chem, DataStructs
from rdkit.Chem import rdFingerprintGenerator

LOGGER = logging.getLogger(__name__)
RADIUS = 2
N_BITS = 2048


def fingerprint_smiles(smiles: str) -> bytes | None:
    molecule = Chem.MolFromSmiles(smiles)
    if molecule is None:
        return None
    generator = rdFingerprintGenerator.GetMorganGenerator(radius=RADIUS, fpSize=N_BITS)
    fingerprint = generator.GetFingerprint(molecule)
    return DataStructs.BitVectToBinaryText(fingerprint)


def generate_fingerprint_file(
    structures_path: Path,
    output_path: Path,
    batch_size: int = 50_000,
) -> dict[str, int]:
    """Create a fixed-size-binary fingerprint dataset in bounded memory."""
    parquet_file = pq.ParquetFile(structures_path)
    writer: pq.ParquetWriter | None = None
    valid = invalid = 0
    schema = pa.schema(
        [
            ("molregno", pa.string()),
            ("canonical_smiles", pa.string()),
            ("fingerprint", pa.binary(N_BITS // 8)),
        ]
    )
    try:
        writer = pq.ParquetWriter(output_path, schema, compression="zstd")
        for batch in parquet_file.iter_batches(batch_size=batch_size):
            rows = []
            for row in batch.to_pylist():
                smiles = row.get("canonical_smiles")
                fingerprint = fingerprint_smiles(smiles) if smiles else None
                if fingerprint is None:
                    invalid += 1
                    continue
                rows.append(
                    {
                        "molregno": str(row["molregno"]),
                        "canonical_smiles": smiles,
                        "fingerprint": fingerprint,
                    }
                )
                valid += 1
            if rows:
                writer.write_table(pa.Table.from_pylist(rows, schema=schema))
    finally:
        if writer:
            writer.close()
    LOGGER.info("Generated %s fingerprints; skipped %s structures", valid, invalid)
    if not valid:
        raise ValueError("No valid compound structures were fingerprinted")
    return {"valid": valid, "invalid": invalid}


def binary_to_fingerprint(value: bytes):
    return DataStructs.CreateFromBinaryText(value)
