from src.fingerprints import N_BITS, fingerprint_smiles


def test_morgan_fingerprint_has_2048_bits():
    fingerprint = fingerprint_smiles("CCO")
    assert fingerprint is not None
    assert len(fingerprint) == N_BITS // 8


def test_invalid_smiles_is_skipped():
    assert fingerprint_smiles("not valid smiles") is None
