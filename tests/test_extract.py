from src.extract import split_molecule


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
