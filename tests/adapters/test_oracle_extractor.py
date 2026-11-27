"""Unit tests for OracleThinAdapter, SQL escaping, value conversion, and StopCoordinator."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest

from oracle2parquet.adapters.outbound.oracle_extractor import (
    INT64_MAX,
    INT64_MIN,
    OracleThinAdapter,
    build_chunk_query,
    classify_oracle_error,
    convert_cell_value,
    escape_oracle_identifier,
)
from oracle2parquet.domain.chunking import ChunkSpec
from oracle2parquet.domain.config import OracleCredentials
from oracle2parquet.domain.errors import (
    InvalidTableNameError,
    PermanentOracleError,
    TransientOracleError,
)
from oracle2parquet.domain.schema import ArrowColumnType, ColumnSpec, TableIdentifier
from oracle2parquet.infrastructure.signals import StopCoordinator


@pytest.mark.parametrize(
    "bad_ident",
    ["", "   ", 'A"B', "A;DROP TABLE X", "A--comment", "A.B", "A\x00B", "A\nB", "A\rB"],
)
def test_escape_oracle_identifier_rejects_injection_strings(bad_ident: str) -> None:
    with pytest.raises(InvalidTableNameError, match="SQL identifier"):
        escape_oracle_identifier(bad_ident)


def test_build_chunk_query_uses_quoted_identifiers_and_bind_variables() -> None:
    table = TableIdentifier("APP", "ORDERS")
    cols = (ColumnSpec("id", "NUMBER", 18, 0), ColumnSpec("note", "VARCHAR2"))
    mid = ChunkSpec("c000001", "range", 10, 20, is_final=False)
    last = ChunkSpec("c000002", "range", 20, 30, is_final=True)
    null_c = ChunkSpec("null", "null", None, None, is_final=False)

    mid_sql, mid_binds = build_chunk_query(table, cols, mid, split_key="id")
    last_sql, _ = build_chunk_query(table, cols, last, split_key="id")
    null_sql, null_binds = build_chunk_query(table, cols, null_c, split_key="id")

    assert mid_sql == (
        'SELECT "ID", "NOTE" FROM "APP"."ORDERS" '
        'WHERE "ID" >= :chunk_start AND "ID" < :chunk_end'
    )
    assert mid_binds == {"chunk_start": 10, "chunk_end": 20}
    assert last_sql.endswith('WHERE "ID" >= :chunk_start AND "ID" <= :chunk_end')
    assert null_sql.endswith('WHERE "ID" IS NULL')
    assert null_binds == {}


def test_convert_cell_value_enforces_exact_int64_and_rejects_float_or_overflow() -> None:
    int_t = ArrowColumnType("int64")

    assert convert_cell_value(Decimal("42"), int_t, "ID") == 42
    with pytest.raises(PermanentOracleError, match="float/bool not allowed"):
        convert_cell_value(42.0, int_t, "ID")
    with pytest.raises(PermanentOracleError, match="int64 overflow"):
        convert_cell_value(Decimal(INT64_MAX + 1), int_t, "ID")


def test_convert_cell_value_rejects_invalid_utf8_and_tz_aware_timestamp() -> None:
    with pytest.raises(PermanentOracleError, match="invalid UTF-8"):
        convert_cell_value(b"\xff\xfe", ArrowColumnType("string"), "NAME")
    with pytest.raises(PermanentOracleError, match="timezone-aware"):
        convert_cell_value(
            datetime(2026, 1, 1, tzinfo=UTC), ArrowColumnType("timestamp_us"), "CREATED_AT"
        )


def test_classify_oracle_error_distinguishes_transient_and_redacts_secret() -> None:
    secret = "MySecret#123"
    transient = classify_oracle_error(RuntimeError(f"ORA-03113: end-of-file ({secret})"), secret)
    permanent = classify_oracle_error(RuntimeError(f"ORA-00942: no table ({secret})"), secret)

    assert isinstance(transient, TransientOracleError)
    assert isinstance(permanent, PermanentOracleError)
    assert secret not in str(transient)
    assert "[REDACTED]" in str(permanent)


class _FakeCursor:
    def __init__(self, batches: list[list[tuple[object, ...]]]) -> None:
        self._batches = list(batches)
        self.arraysize = 0
        self.outputtypehandler: Any = None
        self.executed: list[tuple[str, object]] = []

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return

    def execute(self, sql: str, binds: object = None) -> None:
        self.executed.append((sql, binds))

    def fetchall(self) -> list[tuple[object, ...]]:
        return self._batches.pop(0) if self._batches else []

    def fetchone(self) -> tuple[object, ...] | None:
        batch = self._batches.pop(0) if self._batches else []
        return batch[0] if batch else None

    def fetchmany(self, _size: int) -> list[tuple[object, ...]]:
        return self._batches.pop(0) if self._batches else []


class _FakeConnection:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def cancel(self) -> None:
        return

    def close(self) -> None:
        self.closed = True


def test_oracle_adapter_lists_columns_and_streams_converted_batches() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    cols_cur = _FakeCursor([[("ID", "NUMBER", 18, 0, "N"), ("AMT", "NUMBER", 10, 2, "Y")]])
    data_cur = _FakeCursor([[(Decimal("7"), Decimal("12.34"))]])
    conns = [_FakeConnection(cols_cur), _FakeConnection(data_cur)]
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conns.pop(0))

    columns = adapter.list_columns(table)
    full_chunk = ChunkSpec("full", "full", None, None, True)
    batches = list(adapter.read_chunk(table, columns, full_chunk, 100))

    assert [c.name for c in columns] == ["ID", "AMT"]
    assert cols_cur.executed[0][1] == {"owner": "APP", "table_name": "ORDERS"}
    assert batches == [[[7, Decimal("12.34")]]]


def test_oracle_adapter_cancels_active_connection_via_stop_coordinator() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    coord = StopCoordinator(cancel_timeout_seconds=0.1)
    cancelled: list[bool] = []

    class _CancellableConn(_FakeConnection):
        def cancel(self) -> None:
            cancelled.append(True)

    cur = _FakeCursor([[("ID", "NUMBER", 18, 0, "N")]])
    conn = _CancellableConn(cur)

    class _TriggeringCursor(_FakeCursor):
        def fetchall(self) -> list[tuple[object, ...]]:
            coord.request_stop("signal", "SIGTERM")
            coord.cancel_active_connections()
            return super().fetchall()

    conn = _CancellableConn(_TriggeringCursor([[("ID", "NUMBER", 18, 0, "N")]]))
    adapter = OracleThinAdapter(creds, stop_coordinator=coord, connection_factory=lambda: conn)

    cols = adapter.list_columns(TableIdentifier("APP", "ORDERS"))
    assert [c.name for c in cols] == ["ID"]
    assert cancelled == [True]
    assert conn.closed is True


def test_oracle_adapter_get_min_max_applies_optional_range_bounds() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    c_both = _FakeCursor([[(Decimal("10"), Decimal("50"))]])
    c_one = _FakeCursor([[(Decimal("10"), Decimal("99"))]])
    c_none = _FakeCursor([[(Decimal("1"), Decimal("99"))]])
    conns = [_FakeConnection(c_both), _FakeConnection(c_one), _FakeConnection(c_none)]
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conns.pop(0))

    assert adapter.get_min_max(table, "id", range_start=10, range_end=50) == (10, 50)
    assert c_both.executed[0] == (
        'SELECT MIN("ID"), MAX("ID") FROM "APP"."ORDERS" '
        'WHERE "ID" >= :range_start AND "ID" <= :range_end',
        {"range_start": 10, "range_end": 50},
    )
    adapter.get_min_max(table, "id", range_start=10)
    assert c_one.executed[0][1] == {"range_start": 10}
    adapter.get_min_max(table, "id")
    assert c_none.executed[0] == ('SELECT MIN("ID"), MAX("ID") FROM "APP"."ORDERS"', {})


def test_oracle_adapter_count_rows_applies_range_and_null_chunk() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    c_both = _FakeCursor([[(5,)]])
    c_null = _FakeCursor([[(7,)]])
    c_full = _FakeCursor([[(9,)]])
    conns = [_FakeConnection(c_both), _FakeConnection(c_null), _FakeConnection(c_full)]
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conns.pop(0))

    assert adapter.count_rows(table, split_key="id", range_start=1, range_end=10) == 5
    assert c_both.executed[0] == (
        'SELECT COUNT(*) FROM "APP"."ORDERS" WHERE "ID" >= :range_start AND "ID" <= :range_end',
        {"range_start": 1, "range_end": 10},
    )
    assert adapter.count_rows(table, split_key="id", range_end=10, include_null_chunk=True) == 7
    assert c_null.executed[0] == (
        'SELECT COUNT(*) FROM "APP"."ORDERS" WHERE ("ID" <= :range_end) OR "ID" IS NULL',
        {"range_end": 10},
    )
    assert adapter.count_rows(table) == 9


def test_oracle_adapter_count_rows_requires_split_key_when_ranged() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    adapter = OracleThinAdapter(creds)
    with pytest.raises(PermanentOracleError, match="split_key is required"):
        adapter.count_rows(TableIdentifier("APP", "ORDERS"), range_start=1)


def test_build_chunk_query_rejects_empty_columns_and_invalid_split_key() -> None:
    table = TableIdentifier("APP", "ORDERS")
    cols = (ColumnSpec("ID", "NUMBER", 18, 0),)
    chunk = ChunkSpec("c000001", "range", 1, 10, is_final=False)

    with pytest.raises(PermanentOracleError, match="no columns provided"):
        build_chunk_query(table, (), chunk, split_key="ID")
    with pytest.raises(PermanentOracleError, match="split_key is required"):
        build_chunk_query(table, cols, chunk, split_key=None)
    with pytest.raises(PermanentOracleError, match="not in verified columns"):
        build_chunk_query(table, cols, chunk, split_key="MISSING")


@pytest.mark.parametrize(
    ("value", "col_type", "expected"),
    [
        (Decimal(INT64_MIN), ArrowColumnType("int64"), INT64_MIN),
        (Decimal(INT64_MAX), ArrowColumnType("int64"), INT64_MAX),
        (Decimal("12.34"), ArrowColumnType("decimal128", 5, 2), Decimal("12.34")),
        (42, ArrowColumnType("decimal128", 5, 2), Decimal(42)),
        (date(2026, 1, 1), ArrowColumnType("timestamp_us"), datetime(2026, 1, 1, 0, 0, 0)),
        (datetime(1, 1, 1), ArrowColumnType("timestamp_us"), datetime(1, 1, 1)),
        (
            datetime(9999, 12, 31, 23, 59, 59),
            ArrowColumnType("timestamp_us"),
            datetime(9999, 12, 31, 23, 59, 59),
        ),
    ],
)
def test_convert_cell_value_accepts_valid_boundary_values(
    value: object, col_type: ArrowColumnType, expected: object
) -> None:
    assert convert_cell_value(value, col_type, "COL") == expected


@pytest.mark.parametrize(
    ("value", "col_type", "expected_match"),
    [
        (True, ArrowColumnType("decimal128", 5, 2), "float/bool not allowed"),
        (1.5, ArrowColumnType("decimal128", 5, 2), "float/bool not allowed"),
        (Decimal("NaN"), ArrowColumnType("decimal128", 5, 2), "non-finite Decimal"),
        (Decimal("1000.00"), ArrowColumnType("decimal128", 5, 2), r"decimal128\(5, 2\) overflow"),
        (Decimal("1.234"), ArrowColumnType("decimal128", 5, 2), "decimal128 scale overflow"),
        (Decimal(INT64_MIN - 1), ArrowColumnType("int64"), "int64 overflow"),
        ("\ud800", ArrowColumnType("string"), "invalid UTF-8 string value"),
    ],
)
def test_convert_cell_value_rejects_invalid_decimal_int64_and_utf8(
    value: object, col_type: ArrowColumnType, expected_match: str
) -> None:
    with pytest.raises(PermanentOracleError, match=expected_match):
        convert_cell_value(value, col_type, "COL")


@pytest.mark.parametrize(
    "exc",
    [
        RuntimeError("ORA-03113: eof"),
        RuntimeError("ORA-03114: not connected"),
        RuntimeError("ORA-03135: connection lost"),
        RuntimeError("ORA-12170: timeout"),
        RuntimeError("ORA-12514: listener"),
        RuntimeError("ORA-12541: no listener"),
        RuntimeError("ORA-01013: user requested cancel"),
        RuntimeError("DPY-4011: closed"),
        RuntimeError("DPY-6005: connect failed"),
        TimeoutError("timed out"),
        ConnectionError("reset"),
    ],
)
def test_classify_oracle_error_treats_all_transient_codes_as_retryable(exc: Exception) -> None:
    classified = classify_oracle_error(exc)
    assert isinstance(classified, TransientOracleError)


def test_oracle_adapter_handles_empty_min_max_and_multi_batch_read_chunk() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    cols = (ColumnSpec("ID", "NUMBER", 18, 0),)
    c_null = _FakeCursor([[(None, None)]])
    c_multi = _FakeCursor([[(Decimal("1"),)], [(Decimal("2"),)], []])
    c_empty = _FakeCursor([[]])
    conns = [_FakeConnection(c_null), _FakeConnection(c_multi), _FakeConnection(c_empty)]
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conns.pop(0))

    chunk = ChunkSpec("full", "full", None, None, True)
    assert adapter.get_min_max(table, "ID") == (None, None)
    assert list(adapter.read_chunk(table, cols, chunk, 1)) == [[[1]], [[2]]]
    assert list(adapter.read_chunk(table, cols, chunk, 1)) == []
