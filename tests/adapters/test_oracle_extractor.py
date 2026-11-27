"""Unit tests for OracleThinAdapter, SQL escaping, value conversion, and StopCoordinator."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from oracle2parquet.adapters.outbound.oracle_extractor import (
    INT64_MAX,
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


@pytest.mark.parametrize("bad_ident", ["", "   ", 'A"B', "A;DROP TABLE X", "A--comment", "A.B"])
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


class _HangingConnection:
    def __init__(self) -> None:
        self.blocker = threading.Event()
        self.closed = False

    def cancel(self) -> None:
        self.blocker.wait(timeout=2.0)

    def close(self) -> None:
        self.closed = True
        self.blocker.set()


def test_stop_coordinator_prioritizes_disk_guard_and_force_closes_hanging_cancel() -> None:
    coord = StopCoordinator(cancel_timeout_seconds=0.02)
    conn = _HangingConnection()
    coord.register_connection(conn)

    coord.request_stop("signal", "SIGTERM")
    coord.request_stop("disk_guard", "disk full")
    coord.cancel_active_connections()

    assert coord.reason == "disk_guard"
    assert coord.error_message == "disk full"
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
