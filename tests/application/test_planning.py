"""Integration tests for PlanTableUseCase with real TOML config and in-memory ports."""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal

import pytest

from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader
from oracle2parquet.adapters.outbound.in_memory_planning import (
    InMemoryMinMaxProvider,
    InMemoryPlanningSchemaCatalog,
)
from oracle2parquet.application.planning import PlanTableInput, PlanTableUseCase
from oracle2parquet.domain.chunking import ChunkSpec
from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.errors import (
    ConfigurationError,
    DomainError,
    MaxChunksExceededError,
    UnsupportedOracleTypeError,
)
from oracle2parquet.domain.schema import ColumnSpec, TableIdentifier


def test_plans_chunked_table_end_to_end_from_toml_file(tmp_path: Path) -> None:
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        '[global]\nmax_chunks = 100\n\n[[tables]]\nowner = "sales"\ntable_name = "orders"\n'
        'mode = "chunked"\nsplit_key = "created_at"\nsplit_key_type = "datetime"\n'
        'chunk_width = "1d"\ninclude_null_chunk = true\n',
        encoding="utf-8",
    )
    app_cfg = TomlConfigLoader().load_app_config(config_file)
    table_id = TableIdentifier("SALES", "ORDERS")
    catalog = InMemoryPlanningSchemaCatalog(
        {
            table_id: (
                ColumnSpec("order_id", "NUMBER", 18, 0),
                ColumnSpec("amount", "NUMBER", 12, 2),
                ColumnSpec("created_at", "TIMESTAMP(6)"),
                ColumnSpec("note", "VARCHAR2"),
            )
        }
    )
    min_max = InMemoryMinMaxProvider(
        {(table_id, "CREATED_AT"): (datetime(2026, 1, 1), datetime(2026, 1, 3))}
    )

    result = PlanTableUseCase(catalog, min_max).execute(
        PlanTableInput(table=app_cfg.tables[0], max_chunks=app_cfg.max_chunks)
    )

    assert result.table == table_id
    assert [name for name, _ in result.arrow_schema] == ["ORDER_ID", "AMOUNT", "CREATED_AT", "NOTE"]
    assert [t.logical_name for _, t in result.arrow_schema] == [
        "int64",
        "decimal128(12, 2)",
        "timestamp[us]",
        "string",
    ]
    assert len(result.chunk_plan.range_chunks) == 2
    assert result.chunk_plan.null_chunk == ChunkSpec(
        chunk_id="null", kind="null", start=None, end=None, is_final=False
    )


def test_plans_full_table_without_querying_min_max() -> None:
    table = TableConfig(owner="sales", table_name="regions", mode="full")
    table_id = table.identifier
    catalog = InMemoryPlanningSchemaCatalog(
        {table_id: (ColumnSpec("code", "CHAR"), ColumnSpec("seq", "NUMBER", None, 0))}
    )
    min_max = InMemoryMinMaxProvider({})

    result = PlanTableUseCase(catalog, min_max).execute(PlanTableInput(table=table, max_chunks=10))

    assert [t.logical_name for _, t in result.arrow_schema] == ["string", "decimal128(38, 0)"]
    assert len(result.chunk_plan.chunks) == 1
    assert result.chunk_plan.chunks[0].chunk_id == "full"


def test_planning_rejects_unsupported_column_type() -> None:
    table = TableConfig(owner="sales", table_name="docs", mode="full")
    catalog = InMemoryPlanningSchemaCatalog({table.identifier: (ColumnSpec("body", "CLOB"),)})
    use_case = PlanTableUseCase(catalog, InMemoryMinMaxProvider({}))

    with pytest.raises(UnsupportedOracleTypeError, match="unsupported Oracle type 'CLOB'"):
        use_case.execute(PlanTableInput(table=table, max_chunks=10))


def test_planning_rejects_missing_table() -> None:
    table = TableConfig(owner="sales", table_name="missing", mode="full")
    use_case = PlanTableUseCase(InMemoryPlanningSchemaCatalog({}), InMemoryMinMaxProvider({}))

    with pytest.raises(DomainError, match="has no columns or does not exist"):
        use_case.execute(PlanTableInput(table=table, max_chunks=10))


def test_planning_rejects_unknown_split_key_column() -> None:
    table = TableConfig(
        owner="sales",
        table_name="orders",
        mode="chunked",
        split_key="nonexistent_col",
        split_key_type="int",
        chunk_width=100,
    )
    catalog = InMemoryPlanningSchemaCatalog(
        {table.identifier: (ColumnSpec("id", "NUMBER", 18, 0),)}
    )
    use_case = PlanTableUseCase(catalog, InMemoryMinMaxProvider({}))

    with pytest.raises(ConfigurationError, match="split_key 'NONEXISTENT_COL' not found"):
        use_case.execute(PlanTableInput(table=table, max_chunks=10))


def test_planning_rejects_split_key_type_mismatch() -> None:
    table = TableConfig(
        owner="sales",
        table_name="orders",
        mode="chunked",
        split_key="note",
        split_key_type="int",
        chunk_width=100,
    )
    catalog = InMemoryPlanningSchemaCatalog({table.identifier: (ColumnSpec("note", "VARCHAR2"),)})
    use_case = PlanTableUseCase(catalog, InMemoryMinMaxProvider({}))

    with pytest.raises(ConfigurationError, match="incompatible type 'string'"):
        use_case.execute(PlanTableInput(table=table, max_chunks=10))


def test_planning_rejects_max_chunks_exceeded() -> None:
    table = TableConfig(
        owner="sales",
        table_name="big",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=1,
    )
    catalog = InMemoryPlanningSchemaCatalog(
        {table.identifier: (ColumnSpec("id", "NUMBER", 18, 0),)}
    )
    min_max = InMemoryMinMaxProvider({(table.identifier, "ID"): (0, 50)})
    use_case = PlanTableUseCase(catalog, min_max)

    with pytest.raises(MaxChunksExceededError, match="exceeds max_chunks limit"):
        use_case.execute(PlanTableInput(table=table, max_chunks=10))


def test_planning_forwards_range_bounds_to_min_max_provider() -> None:
    range_start = datetime(2026, 1, 1)
    range_end = datetime(2026, 1, 3)
    table = TableConfig(
        owner="sales",
        table_name="orders",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(days=1),
        range_start=range_start,
        range_end=range_end,
    )
    catalog = InMemoryPlanningSchemaCatalog(
        {table.identifier: (ColumnSpec("created_at", "TIMESTAMP(6)"),)}
    )
    min_max = InMemoryMinMaxProvider({(table.identifier, "CREATED_AT"): (range_start, range_end)})

    result = PlanTableUseCase(catalog, min_max).execute(PlanTableInput(table=table, max_chunks=10))

    assert min_max.calls == [(table.identifier, "CREATED_AT", range_start, range_end)]
    assert len(result.chunk_plan.range_chunks) == 2
    assert result.chunk_plan.range_chunks[0].start == range_start
    assert result.chunk_plan.range_chunks[-1].end == range_end


@pytest.mark.parametrize(
    ("column", "split_key_type", "bounds"),
    [
        (ColumnSpec("k", "NUMBER", 20, 0), "int", (1, 10)),
        (ColumnSpec("k", "DATE"), "datetime", (datetime(2026, 1, 1), datetime(2026, 1, 2))),
    ],
)
def test_planning_accepts_compatible_split_key_types(
    column: ColumnSpec,
    split_key_type: Literal["int", "datetime"],
    bounds: tuple[int, int] | tuple[datetime, datetime],
) -> None:
    width: int | timedelta = 10 if split_key_type == "int" else timedelta(days=1)
    table = TableConfig(
        owner="sales",
        table_name="orders",
        mode="chunked",
        split_key="k",
        split_key_type=split_key_type,
        chunk_width=width,
    )
    catalog = InMemoryPlanningSchemaCatalog({table.identifier: (column,)})
    min_max = InMemoryMinMaxProvider({(table.identifier, "K"): bounds})

    result = PlanTableUseCase(catalog, min_max).execute(PlanTableInput(table=table, max_chunks=10))

    assert len(result.chunk_plan.range_chunks) == 1


@pytest.mark.parametrize(
    ("column", "split_key_type", "expected_logical_type"),
    [
        (ColumnSpec("k", "NUMBER", 12, 2), "int", "decimal128(12, 2)"),
        (ColumnSpec("k", "DATE"), "int", "timestamp[us]"),
        (ColumnSpec("k", "TIMESTAMP(6)"), "int", "timestamp[us]"),
        (ColumnSpec("k", "NUMBER", 18, 0), "datetime", "int64"),
    ],
)
def test_planning_rejects_incompatible_split_key_types(
    column: ColumnSpec,
    split_key_type: Literal["int", "datetime"],
    expected_logical_type: str,
) -> None:
    width: int | timedelta = 10 if split_key_type == "int" else timedelta(days=1)
    table = TableConfig(
        owner="sales",
        table_name="orders",
        mode="chunked",
        split_key="k",
        split_key_type=split_key_type,
        chunk_width=width,
    )
    catalog = InMemoryPlanningSchemaCatalog({table.identifier: (column,)})
    use_case = PlanTableUseCase(catalog, InMemoryMinMaxProvider({}))

    expected = re.escape(f"incompatible type {expected_logical_type!r}")
    with pytest.raises(ConfigurationError, match=expected):
        use_case.execute(PlanTableInput(table=table, max_chunks=10))
