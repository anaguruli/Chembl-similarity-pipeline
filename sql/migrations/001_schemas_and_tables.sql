BEGIN;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS presentation;

CREATE TABLE IF NOT EXISTS silver.chembl_id_lookup (
    chembl_id          TEXT PRIMARY KEY,
    entity_id          TEXT NOT NULL,
    entity_type        TEXT,
    status             TEXT,
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.molecule_dictionary (
    molregno            TEXT PRIMARY KEY,
    chembl_id           TEXT NOT NULL UNIQUE,
    molecule_type       TEXT,
    molecular_species  TEXT,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.compound_properties (
    molregno         TEXT PRIMARY KEY,
    mw_freebase      DOUBLE PRECISION,
    alogp            DOUBLE PRECISION,
    psa              DOUBLE PRECISION,
    cx_logp          DOUBLE PRECISION,
    full_mwt         DOUBLE PRECISION,
    aromatic_rings   INTEGER,
    heavy_atoms      INTEGER,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.compound_structures (
    molregno          TEXT PRIMARY KEY,
    canonical_smiles  TEXT,
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS gold.dim_molecule (
    molecule_key       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    chembl_id          TEXT NOT NULL UNIQUE,
    molecule_type      TEXT,
    mw_freebase        DOUBLE PRECISION,
    alogp              DOUBLE PRECISION,
    psa                DOUBLE PRECISION,
    cx_logp            DOUBLE PRECISION,
    molecular_species TEXT,
    full_mwt           DOUBLE PRECISION,
    aromatic_rings     INTEGER,
    heavy_atoms        INTEGER
);

CREATE TABLE IF NOT EXISTS gold.fact_molecule_similarity (
    source_molecule_key BIGINT NOT NULL
        REFERENCES gold.dim_molecule(molecule_key),
    target_molecule_key BIGINT NOT NULL
        REFERENCES gold.dim_molecule(molecule_key),
    similarity_score DOUBLE PRECISION NOT NULL
        CHECK (similarity_score BETWEEN 0 AND 1),
    has_duplicates_of_last_largest_score BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (source_molecule_key, target_molecule_key),
    CHECK (source_molecule_key <> target_molecule_key)
);

CREATE INDEX IF NOT EXISTS ix_similarity_source_score
    ON gold.fact_molecule_similarity
    (source_molecule_key, similarity_score DESC);

COMMIT;

