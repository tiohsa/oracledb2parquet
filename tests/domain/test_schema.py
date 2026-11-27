"""Unit tests for Oracle schema value objects and deterministic type mapping."""

from __future__ import annotations

import pytest

from oracle2parquet.domain.errors import InvalidTableNameError, UnsupportedOracleTypeError
from oracle2parquet.domain.schema import (
    ArrowColumnType,
    ColumnSpec,
    TableIdentifier,
    map_oracle_column_type,
)


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        (ColumnSpec("id", "NUMBER", 1, 0), ArrowColumnType("int64")),
        (ColumnSpec("id18", "NUMBER", 18, 0), ArrowColumnType("int64")),
        (ColumnSpec("id19", "NUMBER", 19, 0), ArrowColumnType("decimal128", 19, 0)),
        (ColumnSpec("id38", "NUMBER", 38, 0), ArrowColumnType("decimal128", 38, 0)),
        (ColumnSpec("ora_int", "NUMBER", None, 0), ArrowColumnType("decimal128", 38, 0)),
        (ColumnSpec("amount", "NUMBER", 12, 2), ArrowColumnType("decimal128", 12, 2)),
        (ColumnSpec("ratio", "NUMBER", 38, 38), ArrowColumnType("decimal128", 38, 38)),
        (ColumnSpec("dt", "DATE"), ArrowColumnType("timestamp_us")),
        (ColumnSpec("ts0", "TIMESTAMP(0)"), ArrowColumnType("timestamp_us")),
        (ColumnSpec("ts6", "TIMESTAMP(6)"), ArrowColumnType("timestamp_us")),
        (ColumnSpec("ts_bare", "TIMESTAMP"), ArrowColumnType("timestamp_us")),
        (ColumnSpec("v", "VARCHAR2"), ArrowColumnType("string")),
        (ColumnSpec("c", "CHAR"), ArrowColumnType("string")),
        (ColumnSpec("nv", "NVARCHAR2"), ArrowColumnType("string")),
        (ColumnSpec("nc", "NCHAR"), ArrowColumnType("string")),
    ],
)
def test_maps_all_allowed_oracle_types_deterministically(
    column: ColumnSpec, expected: ArrowColumnType
) -> None:
    mapped = map_oracle_column_type(column)

    assert mapped == expected
    assert column.name == column.name.upper()


@pytest.mark.parametrize(
    ("column", "match_pattern"),
    [
        (ColumnSpec("c1", "CLOB"), "unsupported Oracle type 'CLOB'"),
        (ColumnSpec("c2", "BLOB"), "unsupported Oracle type 'BLOB'"),
        (ColumnSpec("c3", "NCLOB"), "unsupported Oracle type 'NCLOB'"),
        (ColumnSpec("c4", "BFILE"), "unsupported Oracle type 'BFILE'"),
        (ColumnSpec("c5", "NUMBER", None, None), "unbounded NUMBER"),
        (ColumnSpec("c6", "NUMBER", 10, None), "unbounded NUMBER"),
        (ColumnSpec("c7", "NUMBER", 10, -1), "unsupported NUMBER\\(10, -1\\) scale"),
        (ColumnSpec("c8", "NUMBER", 5, 6), "unsupported NUMBER\\(5, 6\\) scale"),
        (ColumnSpec("c9", "NUMBER", 39, 0), "unsupported NUMBER precision 39"),
        (ColumnSpec("c10", "TIMESTAMP(7)"), "unsupported Oracle type 'TIMESTAMP\\(7\\)'"),
        (ColumnSpec("c11", "TIMESTAMP(9)"), "unsupported Oracle type 'TIMESTAMP\\(9\\)'"),
        (
            ColumnSpec("c12", "TIMESTAMP(6) WITH TIME ZONE"),
            "unsupported Oracle type 'TIMESTAMP\\(6\\) WITH TIME ZONE'",
        ),
        (
            ColumnSpec("c13", "TIMESTAMP(6) WITH LOCAL TIME ZONE"),
            "unsupported Oracle type 'TIMESTAMP\\(6\\) WITH LOCAL TIME ZONE'",
        ),
        (ColumnSpec("c14", "BINARY_FLOAT"), "unsupported Oracle type 'BINARY_FLOAT'"),
        (ColumnSpec("c15", "BINARY_DOUBLE"), "unsupported Oracle type 'BINARY_DOUBLE'"),
        (ColumnSpec("c16", "FLOAT"), "unsupported Oracle type 'FLOAT'"),
        (ColumnSpec("c17", "RAW"), "unsupported Oracle type 'RAW'"),
        (ColumnSpec("c18", "LONG"), "unsupported Oracle type 'LONG'"),
        (
            ColumnSpec("c19", "INTERVAL DAY TO SECOND"),
            "unsupported Oracle type 'INTERVAL DAY TO SECOND'",
        ),
    ],
)
def test_rejects_disallowed_oracle_types(column: ColumnSpec, match_pattern: str) -> None:
    with pytest.raises(UnsupportedOracleTypeError, match=match_pattern):
        map_oracle_column_type(column)


def test_table_identifier_parses_and_normalizes_uppercase() -> None:
    ident = TableIdentifier.parse(" app_owner . orders_2026 ")

    assert ident == TableIdentifier(owner="APP_OWNER", table_name="ORDERS_2026")
    assert ident.qualified_name == "APP_OWNER.ORDERS_2026"
    assert ident.file_prefix == "APP_OWNER_ORDERS_2026"


@pytest.mark.parametrize("raw", ["", "ORDERS", "A.B.C", "A.", ".B", 'APP."ORDERS"'])
def test_table_identifier_rejects_malformed_inputs(raw: str) -> None:
    with pytest.raises(InvalidTableNameError, match=r"table|owner|forbidden|format"):
        TableIdentifier.parse(raw)
