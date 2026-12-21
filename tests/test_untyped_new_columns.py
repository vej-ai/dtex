"""A new column whose values are all NULL must not be pinned to STRING.

The incident this guards against: an app database gains a boolean column.
On the first run every value is NULL, so the engine typed the new column
STRING and the destination added it as STRING. From the first real value on,
every MERGE failed ("Value of type BOOL cannot be assigned to ..., which has
type STRING") until someone replaced the column by hand.

With a destination that implements ``column_types`` the engine instead keeps
the existing column's type, or leaves a column the table does not have yet out
until a value shows its type.
"""

from __future__ import annotations

import textwrap
from pathlib import Path

import duckdb

import dtex
from dtex.engine.runner import _infer_schema
from dtex.types import FieldType
from tests.test_engine import _query, _write_config, _write_project


def _column_types(db_path: str, table: str) -> dict[str, str]:
    con = duckdb.connect(db_path, read_only=True)
    try:
        rows = con.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = ?",
            [table],
        ).fetchall()
    finally:
        con.close()
    return {str(name): str(dtype) for name, dtype in rows}


def _write_phased_source(tmp_path: Path, name: str, *, declared: bool, phases: str) -> None:
    """A merge stream whose yielded batches depend on the ``phase`` file.

    ``phases`` is the body of a dict literal mapping a phase name to the list
    of batches the stream yields in that run.
    """
    folder = tmp_path / "sources" / name
    folder.mkdir(parents=True)
    schema = (
        "    schema:\n"
        "      - {name: id, type: INTEGER, mode: REQUIRED}\n"
        "      - {name: name, type: STRING}\n"
        if declared
        else ""
    )
    (folder / "register.yaml").write_text(
        f"name: {name}\n"
        "kind: source\n"
        'version: "1.0.0"\n'
        "summary: a stream that grows a column whose first values are NULL.\n"
        "streams:\n"
        "  - name: rows\n"
        f"    table: {name}_rows\n"
        "    primary_key: id\n"
        "    write_disposition: merge\n"
        f"{schema}"
    )
    body = textwrap.indent(textwrap.dedent(phases), "    ")
    (folder / "source.py").write_text(
        "from collections.abc import Iterator\n"
        "from datetime import UTC, datetime\n"
        "from pathlib import Path\n"
        "\n"
        "from dtex import Batch, stream\n"
        "\n"
        "PHASES = {\n"
        f"{body}"
        "}\n"
        "\n"
        "\n"
        '@stream(name="rows")\n'
        "def rows() -> Iterator[Batch]:\n"
        '    phase = (Path(__file__).parent / "phase").read_text().strip()\n'
        "    yield from PHASES[phase]\n"
    )
    _write_config(tmp_path, name=f"{name}_dev", source=name)


def _run(tmp_path: Path, name: str, phase: str, duckdb_path: str) -> dtex.RunResult:
    (tmp_path / "sources" / name / "phase").write_text(phase)
    return dtex.run(
        config=f"{name}_dev",
        project_dir=str(tmp_path),
        destination_params_override={"path": duckdb_path},
    )


def test_all_null_new_column_waits_for_its_first_value(
    tmp_path: Path, duckdb_path: str
) -> None:
    """The incident: NULLs first, a boolean later. Both runs succeed."""
    _write_project(tmp_path)
    _write_phased_source(
        tmp_path,
        "accounts",
        declared=True,
        phases="""\
        "nulls": [[{"id": 1, "name": "a", "is_verified": None}]],
        "values": [[
            {"id": 1, "name": "a", "is_verified": None},
            {"id": 2, "name": "b", "is_verified": True},
        ]],
        """,
    )

    first = _run(tmp_path, "accounts", "nulls", duckdb_path)
    assert first.status.value == "succeeded", first.error
    # Nothing says what type the column is yet, so it is not there yet.
    assert "is_verified" not in _column_types(duckdb_path, "accounts_rows")
    assert _query(duckdb_path, "SELECT id, name FROM accounts_rows") == [(1, "a")]

    second = _run(tmp_path, "accounts", "values", duckdb_path)
    assert second.status.value == "succeeded", second.error
    assert _column_types(duckdb_path, "accounts_rows")["is_verified"] == "BOOLEAN"
    assert _query(
        duckdb_path, "SELECT id, is_verified FROM accounts_rows ORDER BY id"
    ) == [(1, None), (2, True)]


def test_all_null_batch_keeps_the_existing_column_type(
    tmp_path: Path, duckdb_path: str
) -> None:
    """An undeclared column that already exists keeps its type, and NULLs land."""
    _write_project(tmp_path)
    _write_phased_source(
        tmp_path,
        "expiry",
        declared=True,
        phases="""\
        "values": [[
            {"id": 1, "name": "a", "expires_at": datetime(2027, 1, 2, tzinfo=UTC)},
        ]],
        "nulls": [[{"id": 1, "name": "a2", "expires_at": None}]],
        """,
    )

    first = _run(tmp_path, "expiry", "values", duckdb_path)
    assert first.status.value == "succeeded", first.error
    before = _column_types(duckdb_path, "expiry_rows")["expires_at"]
    assert before.startswith("TIMESTAMP")

    second = _run(tmp_path, "expiry", "nulls", duckdb_path)
    assert second.status.value == "succeeded", second.error
    assert _column_types(duckdb_path, "expiry_rows")["expires_at"] == before
    # The row was updated and its value cleared: the column was written, not skipped.
    assert _query(duckdb_path, "SELECT id, name, expires_at FROM expiry_rows") == [
        (1, "a2", None)
    ]


def test_value_arriving_in_a_later_batch_of_the_same_run(
    tmp_path: Path, duckdb_path: str
) -> None:
    """Left out of batch 1, added by batch 2 with the type its value shows."""
    _write_project(tmp_path)
    _write_phased_source(
        tmp_path,
        "later",
        declared=True,
        phases="""\
        "run": [
            [{"id": 1, "name": "a", "score": None}],
            [{"id": 2, "name": "b", "score": 7}],
        ],
        """,
    )
    result = _run(tmp_path, "later", "run", duckdb_path)
    assert result.status.value == "succeeded", result.error
    assert _column_types(duckdb_path, "later_rows")["score"] == "BIGINT"
    assert _query(duckdb_path, "SELECT id, score FROM later_rows ORDER BY id") == [
        (1, None),
        (2, 7),
    ]


def test_schemaless_stream_does_not_pin_an_all_null_column(
    tmp_path: Path, duckdb_path: str
) -> None:
    """The same rule for a stream with no declared schema (first-batch inference)."""
    _write_project(tmp_path)
    _write_phased_source(
        tmp_path,
        "loose",
        declared=False,
        phases="""\
        "nulls": [[{"id": 1, "name": "a", "flag": None}]],
        "values": [[{"id": 2, "name": "b", "flag": False}]],
        """,
    )
    first = _run(tmp_path, "loose", "nulls", duckdb_path)
    assert first.status.value == "succeeded", first.error
    assert "flag" not in _column_types(duckdb_path, "loose_rows")

    second = _run(tmp_path, "loose", "values", duckdb_path)
    assert second.status.value == "succeeded", second.error
    assert _column_types(duckdb_path, "loose_rows")["flag"] == "BOOLEAN"
    assert _query(duckdb_path, "SELECT id, flag FROM loose_rows ORDER BY id") == [
        (1, None),
        (2, False),
    ]


def test_infer_schema_skip_untyped() -> None:
    batch = [{"id": 1, "a": None, "b": None}, {"id": 2, "a": None, "b": "x"}]
    assert _infer_schema(batch).names == ("id", "a", "b")
    skipped = _infer_schema(batch, skip_untyped=True)
    assert skipped.names == ("id", "b")
    assert skipped.field("b").type is FieldType.STRING
