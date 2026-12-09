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
        (ColumnSpec("tiny_dec", "NUMBER", 1, 1), ArrowColumnType("decimal128", 1, 1)),
        (ColumnSpec("dec18", "NUMBER", 18, 1), ArrowColumnType("decimal128", 18, 1)),
        (ColumnSpec("dec19", "NUMBER", 19, 1), ArrowColumnType("decimal128", 19, 1)),
        (ColumnSpec("amount", "NUMBER", 12, 2), ArrowColumnType("decimal128", 12, 2)),
        (ColumnSpec("ratio", "NUMBER", 38, 38), ArrowColumnType("decimal128", 38, 38)),
        (ColumnSpec("f_bare", "FLOAT"), ArrowColumnType("float64")),
        (ColumnSpec("f_min", "FLOAT", 1, None), ArrowColumnType("float64")),
        (ColumnSpec("f_real", "FLOAT", 63, None), ArrowColumnType("float64")),
        (ColumnSpec("f_max", "FLOAT", 126, None), ArrowColumnType("float64")),
        (ColumnSpec("dt", "DATE"), ArrowColumnType("timestamp_us")),
        (ColumnSpec("ts0", "TIMESTAMP(0)"), ArrowColumnType("timestamp_us")),
        (ColumnSpec("ts1", "TIMESTAMP(1)"), ArrowColumnType("timestamp_us")),
        (ColumnSpec("ts3", "TIMESTAMP(3)"), ArrowColumnType("timestamp_us")),
        (ColumnSpec("ts5", "TIMESTAMP(5)"), ArrowColumnType("timestamp_us")),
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
        (ColumnSpec("c9b", "NUMBER", 0, 0), "unsupported NUMBER precision 0"),
        (ColumnSpec("c10", "TIMESTAMP(7)"), "unsupported Oracle type 'TIMESTAMP\\(7\\)'"),
        (ColumnSpec("c10b", "TIMESTAMP(8)"), "unsupported Oracle type 'TIMESTAMP\\(8\\)'"),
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
        (ColumnSpec("c16a", "FLOAT", 0, None), "unsupported FLOAT precision 0"),
        (ColumnSpec("c16b", "FLOAT", 127, None), "unsupported FLOAT precision 127"),
        (ColumnSpec("c16c", "FLOAT", 63, 2), "unsupported FLOAT scale 2"),
        (ColumnSpec("c17", "RAW"), "unsupported Oracle type 'RAW'"),
        (ColumnSpec("c18", "LONG"), "unsupported Oracle type 'LONG'"),
        (ColumnSpec("c18b", "LONG RAW"), "unsupported Oracle type 'LONG RAW'"),
        (ColumnSpec("c18c", "ROWID"), "unsupported Oracle type 'ROWID'"),
        (
            ColumnSpec("c19", "INTERVAL DAY TO SECOND"),
            "unsupported Oracle type 'INTERVAL DAY TO SECOND'",
        ),
        (
            ColumnSpec("c20", "INTERVAL YEAR TO MONTH"),
            "unsupported Oracle type 'INTERVAL YEAR TO MONTH'",
        ),
        (ColumnSpec("c21", "XMLTYPE"), "unsupported Oracle type 'XMLTYPE'"),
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


@pytest.mark.parametrize(
    ("raw", "match_pattern"),
    [
        ("", "must be in 'OWNER.TABLE_NAME' format"),
        ("ORDERS", "must be in 'OWNER.TABLE_NAME' format"),
        ("A.B.C", "must be in 'OWNER.TABLE_NAME' format"),
        ("A.", "table name must not be empty"),
        (".B", "owner must not be empty"),
        ('APP."ORDERS"', "contains forbidden characters"),
    ],
)
def test_table_identifier_rejects_malformed_inputs(raw: str, match_pattern: str) -> None:
    with pytest.raises(InvalidTableNameError, match=match_pattern):
        TableIdentifier.parse(raw)


@pytest.mark.parametrize("bad_type", ["", "   "])
def test_column_spec_rejects_empty_data_type(bad_type: str) -> None:
    with pytest.raises(UnsupportedOracleTypeError, match="empty Oracle data type"):
        ColumnSpec("id", bad_type)


@pytest.mark.parametrize("bad_name", ["col\x00name", "col\nname", "col\rname"])
def test_column_spec_rejects_forbidden_characters_in_name(bad_name: str) -> None:
    with pytest.raises(InvalidTableNameError, match="contains forbidden characters"):
        ColumnSpec(bad_name, "NUMBER", 10, 0)


def test_arrow_column_type_logical_name() -> None:
    assert ArrowColumnType("int64").logical_name == "int64"
    assert ArrowColumnType("float64").logical_name == "float64"
    assert ArrowColumnType("decimal128", 12, 2).logical_name == "decimal128(12, 2)"
    assert ArrowColumnType("timestamp_us").logical_name == "timestamp[us]"
    assert ArrowColumnType("string").logical_name == "string"
