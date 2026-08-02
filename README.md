# ChEMBL Molecular Similarity Pipeline

An Airflow-orchestrated ETL/DWH project, built for the **Data Engineering
School 2026** final work, that ingests ChEMBL molecules, computes Morgan
fingerprints with RDKit, calculates Tanimoto similarity against the full
ChEMBL molecule set, and stores the top-10 most similar molecules for 100
source molecules in a PostgreSQL data mart, together with analytical views
built on top of it.

## Contents

- [Architecture](#architecture)
- [Repository structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Launch](#launch)
- [Running the pipeline](#running-the-pipeline)
- [Workflow](#workflow)
- [S3 layout](#s3-layout)
- [Data mart](#data-mart)
- [Analytical views](#analytical-views)
- [Example result](#example-result)
- [Tests](#tests)
- [Failure notifications](#failure-notifications)
- [Environment check](#environment-check)
- [Reset](#reset)
- [Demo deliverable](#demo-deliverable)

## Architecture

```mermaid
flowchart TD
    A["ChEMBL REST API"] --> B["Bronze S3<br/>4 requested tables"]
    B --> C["Silver PostgreSQL<br/>validated source data"]
    B --> D["RDKit Morgan fingerprints<br/>radius 2, 2,048 bits"]
    D --> E["Full Tanimoto tables<br/>one Parquet per source"]
    C --> F["Gold PostgreSQL mart"]
    E --> F
    F --> G["Presentation views"]
```

The project uses a three-layer DWH design:

| Layer | Location | Contents |
|---|---|---|
| Bronze | S3 | `chembl_id_lookup`, `molecule_dictionary`, `compound_properties`, `compound_structures` snapshots, written as Zstandard-compressed Parquet |
| Silver | S3 + PostgreSQL | Validated source tables, Morgan fingerprints, full per-source Tanimoto score tables |
| Gold | S3 + PostgreSQL | Top-10 result file, `dim_molecule`, `fact_molecule_similarity`, and `presentation` schema analytical views |

All project objects live under this S3 root:

```text
s3://de-school-educational-data/final_task/guruli_ana/
```

## Repository structure

```text
.
├── dags/
│   ├── chembl_similarity_pipeline.py   # main DAG: chembl_molecule_similarity
│   └── notification_demo.py            # DAG that only exists to exercise Teams alerts
├── src/
│   ├── config.py         # Settings dataclass, env-var driven, validated
│   ├── database.py       # migrations, silver COPY load, gold load + pivot refresh
│   ├── extract.py        # ChEMBL API paging -> bronze Parquet
│   ├── fingerprints.py   # RDKit Morgan fingerprint generation
│   ├── notifications.py  # Microsoft Teams failure webhook (Adaptive Card)
│   ├── quality.py        # bronze row/column checks, gold quality gate
│   ├── similarity.py     # bulk Tanimoto + top-10 selection with tie flagging
│   └── storage.py        # S3 upload/download/JSON helpers, temp dirs
├── sql/migrations/
│   ├── 001_schemas_and_tables.sql   # bronze/silver/gold/presentation schemas + tables
│   └── 002_views.sql                # analytical views + pivot-refresh function
├── scripts/
│   └── check_environment.py   # fail-fast S3 + DWH connectivity check
├── tests/
│   ├── test_config.py
│   ├── test_extract.py
│   ├── test_fingerprints.py
│   └── test_similarity.py
├── assets/               # images used by the Teams failure-notification cards
├── docker-compose.yml
├── Dockerfile
├── Makefile
├── pytest.ini
├── requirements.txt
├── .env.example
└── .gitignore
```

## Prerequisites

- Docker Desktop with at least 8 GB RAM allocated.
- AWS credentials with read/write access to
  `de-school-educational-data/final_task/guruli_ana/`, provided either as:
  - a static access key/secret pair in `.env`, or
  - an AWS CLI/SSO profile on the host (the compose file mounts
    `${USERPROFILE}/.aws` into the containers on Windows hosts — adjust the
    volume mount if you develop on macOS/Linux, where the equivalent path is
    `${HOME}/.aws`).
- Outbound network access to `https://www.ebi.ac.uk` (ChEMBL REST API).
- A Microsoft Teams incoming webhook URL if you want failure notifications
  (optional — the pipeline runs without one).

Do not commit `.env`, AWS keys, database passwords, Airflow logs, or generated
data — all of these are already covered by `.gitignore`.

## Configuration

All configuration is environment-driven and validated by `src/config.py`.
Copy `.env.example` to `.env` and adjust as needed:

| Variable | Default | Purpose |
|---|---|---|
| `AIRFLOW_UID` | `50000` | UID Airflow containers run as |
| `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD` | `admin` / `admin` | Airflow UI login (Airflow's `SimpleAuthManager`) |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | — | Static AWS credentials (omit if using an SSO profile instead) |
| `AWS_DEFAULT_REGION` | `eu-central-1` | AWS region |
| `S3_BUCKET` | `de-school-educational-data` | Shared course bucket |
| `S3_PREFIX` | `final_task/guruli_ana` | Project root inside the bucket; must start with `final_task/` |
| `S3_ENDPOINT_URL` | *(blank)* | Leave blank for AWS; set to `http://minio:9000` for local integration testing |
| `DWH_HOST` / `DWH_PORT` / `DWH_DATABASE` / `DWH_USER` / `DWH_PASSWORD` | `dwh` / `5432` / `chembl` / `chembl` / `change_me` | Project data-warehouse PostgreSQL connection |
| `PIPELINE_MODE` | `sample` | `sample` processes a bounded API subset; `full` ingests all of ChEMBL |
| `CHEMBL_SAMPLE_LIMIT` | `5000` | Molecule cap when `PIPELINE_MODE=sample` |
| `SOURCE_MOLECULE_COUNT` | `100` | Number of source molecules to rank top-10 matches for |
| `CHEMBL_PAGE_SIZE` | `1000` | Page size for ChEMBL API requests |
| `CHEMBL_API_BASE` | `https://www.ebi.ac.uk/chembl/api/data` | ChEMBL REST API base URL |
| `FAILURE_WEBHOOK_URL` | *(blank)* | Microsoft Teams incoming webhook for failure alerts |
| `AIRFLOW_API_JWT_SECRET` | — | Shared JWT secret required across all Airflow components |

Set a private `DWH_PASSWORD` and `AIRFLOW_API_JWT_SECRET`, and your real AWS
credentials, before starting the stack.

## Launch

Using the provided `Makefile`:

```bash
make setup   # copies .env.example -> .env (if missing), builds images, runs airflow db migrate
make start   # docker compose up -d
```

Or equivalently, step by step:

1. Create the private environment file:

   ```bash
   cp .env.example .env
   ```

2. Fill in `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, a private `DWH_PASSWORD`,
   and an `AIRFLOW_API_JWT_SECRET` in `.env`.

3. Build and initialize:

   ```bash
   docker compose build
   docker compose up airflow-init
   docker compose up -d
   ```

4. Open `http://localhost:8080` and log in with `AIRFLOW_ADMIN_USERNAME` /
   `AIRFLOW_ADMIN_PASSWORD` from `.env` (defaults to `admin` / `admin`).

The stack brings up two PostgreSQL instances: an internal Airflow metadata
database, and the project's own data-warehouse database (`dwh`), which is
also published on host port `5433` if you want to inspect it directly with
`psql` or a GUI client.

## Running the pipeline

Trigger the `chembl_molecule_similarity` DAG from the UI (or the CLI/API) with
a JSON config.

For a first, fast validation run:

```json
{
  "mode": "sample",
  "sample_limit": 5000,
  "source_count": 100
}
```

For the final, complete ingestion:

```json
{
  "mode": "full",
  "source_count": 100
}
```

Full ChEMBL processing is computationally expensive: runtime and storage
depend on the current ChEMBL release size and the CPU/RAM allocated to
Docker. Each of the 100 sources is compared against every molecule that has a
valid structure, so a full run produces roughly `100 × molecule_count` score
rows, written across the per-source Parquet files in the silver similarity
layer.

There is also a small `notification_demo` DAG included purely to exercise the
Teams failure-notification path end-to-end (see
[Failure notifications](#failure-notifications)) — it is not part of the
ChEMBL workflow and can be left paused.

## Workflow

The `chembl_molecule_similarity` DAG runs these tasks in sequence:

1. **`migrate_database`** — applies `sql/migrations/*.sql` in order, creating
   the bronze/silver/gold/presentation schemas, tables, and views.
2. **`ingest_chembl`** — pages through the ChEMBL molecule web service,
   normalizes nested records into the four requested logical tables, and
   writes them as Zstandard-compressed Parquet; a bronze row/column check
   runs before upload.
3. **`load_silver_layer`** — downloads the bronze files and atomically
   (truncate + load in one transaction) loads the four tables into
   PostgreSQL.
4. **`fingerprint_compounds`** — parses each canonical SMILES with RDKit and
   writes 2,048-bit Morgan fingerprints (radius 2) as fixed-width 256-byte
   binary values; invalid SMILES are skipped and counted in a quality report.
5. **`calculate_similarities`** — deterministically selects 100 source
   molecules spread evenly across the dataset, excludes self-comparisons,
   computes bulk Tanimoto similarity against every other valid molecule in
   batches, writes the full score table for each source to a
   source-partitioned Parquet file, and keeps the ten best matches per
   source (with tie handling — see below).
6. **`build_data_mart`** — loads only the molecules referenced by the top-10
   matches into `gold.dim_molecule`, writes the 1,000 top-10 rows into
   `gold.fact_molecule_similarity`, and refreshes the data-driven similarity
   pivot view.
7. **`quality_gate`** — checks the distinct source count, total fact count,
   similarity score range, and the absence of self-comparisons, then writes
   a quality report to S3.

If more targets share the tenth-place score than can fit in the top 10,
returned rows at that cutoff score are flagged
`has_duplicates_of_last_largest_score = true`; the target ChEMBL ID provides
a deterministic tie-break so results are reproducible across runs.

## S3 layout

```text
final_task/guruli_ana/
├── bronze/chembl/
│   ├── chembl_id_lookup.parquet
│   ├── molecule_dictionary.parquet
│   ├── compound_properties.parquet
│   └── compound_structures.parquet
├── silver/
│   ├── fingerprints/
│   │   ├── morgan_r2_2048.parquet
│   │   └── quality_report.json
│   └── similarities/
│       └── source_chembl_id=CHEMBL.../scores.parquet
└── gold/
    ├── top_10_similarities.json
    └── quality_report.json
```

## Data mart

`gold.dim_molecule` (only molecules referenced by the fact table) contains:

- `chembl_id`, `molecule_type`, `mw_freebase`, `alogp`, `psa`, `cx_logp`
- `molecular_species`, `full_mwt`, `aromatic_rings`, `heavy_atoms`

`gold.fact_molecule_similarity` contains the source and target molecule
surrogate keys, the Tanimoto similarity score (constrained to `[0, 1]`), and
the `has_duplicates_of_last_largest_score` flag. Self-comparisons are
rejected by a table check constraint, and each `(source, target)` pair is
unique.

## Analytical views

All views live in the `presentation` schema and are built on top of the top-10
gold mart:

```sql
SELECT * FROM presentation.v_avg_similarity_per_source;
SELECT * FROM presentation.v_avg_alogp_deviation;
SELECT * FROM presentation.v_similarity_pivot;
SELECT * FROM presentation.v_similarity_navigation;
SELECT * FROM presentation.v_similarity_rollup;
```

- **`v_avg_similarity_per_source`** — average top-10 similarity score per
  source molecule.
- **`v_avg_alogp_deviation`** — average absolute deviation of a matched
  target's `alogp` from its source molecule's `alogp`.
- **`v_similarity_pivot`** — one row per target ChEMBL ID, one column per
  source molecule, each cell the corresponding similarity score. Because
  PostgreSQL views have a fixed column list but the 10 chosen sources are
  data-driven, this view is generated by the
  `presentation.refresh_similarity_pivot()` function, which picks 10
  reproducibly pseudo-random sources (ordered by `MD5(chembl_id)`) and
  rebuilds the view with `CREATE OR REPLACE VIEW`. `build_data_mart` calls
  this function automatically after every load, so the view always reflects
  the current mart.
- **`v_similarity_navigation`** — for every (source, target, score) row,
  adds the next most similar target using `LEAD`, and the second-most
  similar target overall using `NTH_VALUE`.
- **`v_similarity_rollup`** — average similarity score grouped by source
  molecule, by (aromatic rings, heavy atoms), by heavy atoms alone, and
  across the whole dataset, all in a single query using `GROUPING SETS`
  (no `UNION`/`UNION ALL`), with aggregation-produced `NULL`s in the
  grouping columns replaced by the string `'TOTAL'`.

## Example Result

The following example shows the **Top-10 most similar molecules** produced by the pipeline for the source molecule **CHEMBL10**.

| Rank | Source Molecule | Target Molecule | Tanimoto Score | Duplicate Cutoff Flag |
|-----:|-----------------|-----------------|---------------:|:---------------------:|
| 1 | CHEMBL10 | CHEMBL6252 | 0.61224490 | False |
| 2 | CHEMBL10 | CHEMBL269339 | 0.40677966 | False |
| 3 | CHEMBL10 | CHEMBL269561 | 0.37931034 | False |
| 4 | CHEMBL10 | CHEMBL266707 | 0.32758621 | False |
| 5 | CHEMBL10 | CHEMBL7149 | 0.31147541 | False |
| 6 | CHEMBL10 | CHEMBL7017 | 0.31034483 | False |
| 7 | CHEMBL10 | CHEMBL267193 | 0.29687500 | False |
| 8 | CHEMBL10 | CHEMBL6893 | 0.29090909 | False |
| 9 | CHEMBL10 | CHEMBL7370 | 0.27272727 | False |
| 10 | CHEMBL10 | CHEMBL8627 | 0.25454545 | **True** |

The final result is marked with `has_duplicates_of_last_largest_score = True`, indicating that additional molecules had the same similarity score as the tenth-ranked molecule but could not all be included in the Top-10 list.

Example SQL:

```sql
SELECT
    source.chembl_id AS source_chembl_id,
    target.chembl_id AS target_chembl_id,
    fact.similarity_score,
    fact.has_duplicates_of_last_largest_score
FROM gold.fact_molecule_similarity AS fact
JOIN gold.dim_molecule AS source
  ON source.molecule_key = fact.source_molecule_key
JOIN gold.dim_molecule AS target
  ON target.molecule_key = fact.target_molecule_key
ORDER BY source.chembl_id, fact.similarity_score DESC
LIMIT 10;
```

## Tests

```bash
make test
# equivalent to:
docker compose run --rm airflow-api-server pytest
```

Every module in `src/` that doesn't require a live Postgres/S3 connection is
covered; database-heavy code paths (`src/database.py`, and the SQL-level
behavior of `src/quality.py`) are covered by mocking the connection so the
validation logic is still tested in isolation. Coverage includes:

- `test_config.py` — the `S3_PREFIX` root validation, valid/invalid
  `PIPELINE_MODE` values, rejection of non-positive integer settings,
  prefix normalization, blank-optional-field handling, `dwh_url` assembly,
  and the full set of defaults.
- `test_extract.py` — nested ChEMBL API records are split into the four
  required logical tables (including when nested sections are missing),
  `iter_molecules` follows pagination and truncates correctly at the sample
  limit, `extract_to_parquet` writes all required tables across multiple
  flushes and raises when no molecules are produced, and `upload_bronze`
  uploads every table under the `bronze/chembl/` prefix.
- `test_fingerprints.py` — generated Morgan fingerprints are 2,048 bits
  wide, deterministic for identical SMILES, distinct for different
  molecules, invalid SMILES are skipped, `binary_to_fingerprint` round-trips
  correctly, and `generate_fingerprint_file` reports accurate valid/invalid
  counts (including raising when nothing is valid) across different batch
  sizes.
- `test_similarity.py` — top-10 selection excludes the source molecule
  itself and correctly ranks non-tied scores, rows tied at the tenth-place
  score are all flagged with `has_duplicates_of_last_largest_score`, and
  `select_source_molecules` is deterministic, spreads across the dataset,
  and raises when there aren't enough molecules to choose from.
- `test_quality.py` — `validate_bronze` accepts well-formed tables and
  rejects both missing columns and insufficient row counts; `validate_gold`
  (using a mocked database connection) accepts matching counts and rejects
  wrong source counts, wrong fact counts, and invalid similarity facts.
- `test_notifications.py` — the Teams webhook call is skipped entirely when
  `FAILURE_WEBHOOK_URL` is unset, a posted Adaptive Card carries the correct
  DAG/task/attempt facts, the demo DAG's stage escalates by attempt number,
  and unknown attempt numbers fall back to the default stage.
- `test_storage.py` — S3 key construction from the configured prefix,
  upload/download round-trips, JSON upload/read round-trips with the
  correct content type, and temporary-directory cleanup (all against a
  mocked S3 client, so no AWS credentials are needed to run the suite).

## Failure notifications

Set `FAILURE_WEBHOOK_URL` in `.env` to a private Teams-compatible incoming
webhook. Every task in the main DAG has retries and a shared
`on_failure_callback` (`src/notifications.notify_failure`) that posts an
Adaptive Card with the failing DAG, task, run ID, and attempt number to
Teams. Never commit the webhook URL to Git.

The included `notification_demo` DAG is a small, deliberately-failing task
used to exercise this path in isolation (it escalates through a themed set
of images on each retry) — trigger it whenever you want to verify the Teams
integration without running the full pipeline.

Failures on the real `chembl_molecule_similarity` DAG always use the same
default card image below (`assets/entity_judge.png`); the escalating
image-per-attempt sequence only applies to `notification_demo`:

![Teams failure notification card](assets/entity_judge.png)

## Screenshots

A few screenshots from the project:

- **DAG Graph view** for `chembl_molecule_similarity`, showing the full
  `migrate_database → ingest_chembl → load_silver_layer → fingerprint_compounds
  → calculate_similarities → build_data_mart → quality_gate` chain.
![DAG Graph view](results/dag_graph.png)
- **Grid view of a successful run** — all tasks green, confirms retries and
  the failure callback are wired up even though nothing failed.
![DAG Run view](results/dag_run.png)
- **A live Teams channel** showing the Adaptive Card rendered end-to-end
  (trigger `notification_demo` once to generate this for free).
![Notification](results/screenshot.jpg)
- **S3 bucket listing** under `final_task/guruli_ana/`, showing the
  bronze/silver/gold layout actually got written.
![S3](results/s3.png)

## Environment check

Before triggering a run, you can fail fast on missing configuration or
connectivity issues:

```bash
docker compose run --rm airflow-api-server python scripts/check_environment.py
```

This validates the resolved `Settings`, confirms the target S3 bucket is
reachable, and confirms the data-warehouse connection is up.

## Reset

```bash
make clean
# equivalent to:
docker compose down --volumes --remove-orphans
```

This removes the local Airflow and DWH databases. It does not delete any S3
objects.