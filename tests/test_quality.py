from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import src.quality as quality
from src.config import Settings
from src.quality import validate_bronze, validate_gold


TABLES = ["chembl_id_lookup", "molecule_dictionary", "compound_properties", "compound_structures"]


def _write_table(path: Path, columns: list[str], num_rows: int):
    schema = pa.schema([(column, pa.string()) for column in columns])
    rows = [{column: str(i) for column in columns} for i in range(num_rows)]
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


def test_validate_bronze_accepts_sufficient_well_formed_tables(tmp_path):
    from src.extract import TABLE_COLUMNS

    paths = {}
    for table, columns in TABLE_COLUMNS.items():
        path = tmp_path / f"{table}.parquet"
        _write_table(path, columns, num_rows=20)
        paths[table] = path

    counts = validate_bronze(paths, minimum_rows=10)

    assert counts == {table: 20 for table in TABLE_COLUMNS}


def test_validate_bronze_rejects_too_few_rows(tmp_path):
    from src.extract import TABLE_COLUMNS

    paths = {}
    for table, columns in TABLE_COLUMNS.items():
        path = tmp_path / f"{table}.parquet"
        rows = 5 if table == "compound_structures" else 20
        _write_table(path, columns, num_rows=rows)
        paths[table] = path

    with pytest.raises(ValueError, match="compound_structures has 5 rows"):
        validate_bronze(paths, minimum_rows=10)


def test_validate_bronze_rejects_missing_columns(tmp_path):
    from src.extract import TABLE_COLUMNS

    paths = {}
    for table, columns in TABLE_COLUMNS.items():
        path = tmp_path / f"{table}.parquet"
        use_columns = columns[:-1] if table == "molecule_dictionary" else columns
        _write_table(path, use_columns, num_rows=20)
        paths[table] = path

    with pytest.raises(ValueError, match="molecule_dictionary is missing columns"):
        validate_bronze(paths, minimum_rows=10)


class _FakeResult:
    def __init__(self, value):
        self._value = value

    def scalar_one(self):
        return self._value


class _FakeConnection:
    def __init__(self, values):
        self._values = list(values)

    def execute(self, *_args, **_kwargs):
        return _FakeResult(self._values.pop(0))

    def __enter__(self):
        return self

    def __exit__(self, *_exc_info):
        return False


class _FakeEngine:
    def __init__(self, values):
        self._values = values

    def connect(self):
        return _FakeConnection(self._values)


def test_validate_gold_passes_with_matching_counts(monkeypatch):
    # Order matches validate_gold's three queries: source_count, fact_count,
    # invalid_count.
    monkeypatch.setattr(quality, "engine", lambda settings: _FakeEngine([100, 1000, 0]))

    results = validate_gold(Settings(), expected_sources=100)

    assert results == {"sources": 100, "facts": 1000}


def test_validate_gold_rejects_wrong_source_count(monkeypatch):
    monkeypatch.setattr(quality, "engine", lambda settings: _FakeEngine([99, 990, 0]))

    with pytest.raises(ValueError, match="Expected 100 sources, got 99"):
        validate_gold(Settings(), expected_sources=100)


def test_validate_gold_rejects_wrong_fact_count(monkeypatch):
    monkeypatch.setattr(quality, "engine", lambda settings: _FakeEngine([100, 999, 0]))

    with pytest.raises(ValueError, match="Expected 1000 facts, got 999"):
        validate_gold(Settings(), expected_sources=100)


def test_validate_gold_rejects_invalid_facts(monkeypatch):
    monkeypatch.setattr(quality, "engine", lambda settings: _FakeEngine([100, 1000, 3]))

    with pytest.raises(ValueError, match="Found 3 invalid similarity facts"):
        validate_gold(Settings(), expected_sources=100)
