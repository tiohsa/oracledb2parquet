"""Unit tests for OracleThinAdapter, SQL escaping, value conversion, and StopCoordinator."""

from __future__ import annotations

import logging
import math
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest

from oracle2parquet.adapters.outbound.oracle_extractor import (
    INT64_MAX,
    INT64_MIN,
    ChunkQueryOptions,
    OracleThinAdapter,
    _format_sql_for_log,
    build_chunk_query,
    classify_oracle_error,
    convert_cell_value,
    escape_oracle_identifier,
)
from oracle2parquet.domain.chunking import ChunkSpec
from oracle2parquet.domain.config import (
    ColumnSelection,
    JoinCondition,
    JoinConfig,
    OracleCredentials,
    TableConfig,
)
from oracle2parquet.domain.errors import (
    InvalidTableNameError,
    PermanentOracleError,
    TransientOracleError,
)
from oracle2parquet.domain.recommendation import TableStats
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
    c_both = _FakeCursor([[(Decimal("10"),)], [(Decimal("50"),)]])
    c_one = _FakeCursor([[(Decimal("10"),)], [(Decimal("99"),)]])
    c_none = _FakeCursor([[(Decimal("1"),)], [(Decimal("99"),)]])
    conns = [_FakeConnection(c_both), _FakeConnection(c_one), _FakeConnection(c_none)]
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conns.pop(0))

    r_both = adapter.get_min_max(table, "id", range_start=10, range_end=50)
    r_one = adapter.get_min_max(table, "id", range_start=10)
    r_none = adapter.get_min_max(table, "id")

    assert (r_both, r_one, r_none) == ((10, 50), (10, 99), (1, 99))
    assert c_both.executed == [
        (
            'SELECT MIN("ID") FROM "APP"."ORDERS" '
            'WHERE "ID" >= :range_start AND "ID" <= :range_end',
            {"range_start": 10, "range_end": 50},
        ),
        (
            'SELECT MAX("ID") FROM "APP"."ORDERS" '
            'WHERE "ID" >= :range_start AND "ID" <= :range_end',
            {"range_start": 10, "range_end": 50},
        ),
    ]
    assert [binds for _, binds in c_one.executed] == [{"range_start": 10}, {"range_start": 10}]
    assert c_none.executed == [
        ('SELECT MIN("ID") FROM "APP"."ORDERS"', {}),
        ('SELECT MAX("ID") FROM "APP"."ORDERS"', {}),
    ]


def test_oracle_adapter_get_min_max_short_circuits_when_min_is_null() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    cur = _FakeCursor([[(None,)]])
    conn = _FakeConnection(cur)
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conn)

    assert adapter.get_min_max(table, "ID") == (None, None)
    assert cur.executed == [('SELECT MIN("ID") FROM "APP"."ORDERS"', {})]
    assert conn.closed is True


def test_oracle_adapter_get_min_max_rejects_null_max_after_non_null_min() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    cur = _FakeCursor([[(Decimal("10"),)], [(None,)]])
    conn = _FakeConnection(cur)
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conn)

    with pytest.raises(PermanentOracleError, match="returned NULL after non-NULL MIN"):
        adapter.get_min_max(table, "ID")
    assert len(cur.executed) == 2
    assert conn.closed is True


def test_oracle_adapter_get_min_max_short_circuits_on_min_error() -> None:
    class _FailingMinCursor(_FakeCursor):
        def execute(self, sql: str, binds: object = None) -> None:
            super().execute(sql, binds)
            raise RuntimeError("ORA-03113: end-of-file on communication channel")

    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    cur = _FailingMinCursor([])
    conn = _FakeConnection(cur)
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conn)

    with pytest.raises(TransientOracleError, match="ORA-03113"):
        adapter.get_min_max(table, "ID")
    assert len(cur.executed) == 1
    assert conn.closed is True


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
        (Decimal("3.14159265358979323846"), ArrowColumnType("float64"), 3.141592653589793),
        (Decimal("-0.0"), ArrowColumnType("float64"), -0.0),
        (Decimal("1.5E+20"), ArrowColumnType("float64"), 1.5e20),
        (42, ArrowColumnType("float64"), 42.0),
        (1.25, ArrowColumnType("float64"), 1.25),
        (None, ArrowColumnType("float64"), None),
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
        (True, ArrowColumnType("float64"), "bool not allowed"),
        (False, ArrowColumnType("float64"), "bool not allowed"),
        ("1.5", ArrowColumnType("float64"), "unexpected value type str for float64"),
        (10**400, ArrowColumnType("float64"), "float64 overflow"),
        ("\ud800", ArrowColumnType("string"), "invalid UTF-8 string value"),
    ],
)
def test_convert_cell_value_rejects_invalid_decimal_int64_and_utf8(
    value: object, col_type: ArrowColumnType, expected_match: str
) -> None:
    with pytest.raises(PermanentOracleError, match=expected_match):
        convert_cell_value(value, col_type, "COL")


@pytest.mark.parametrize(
    ("value", "expected_kind"),
    [
        (Decimal("NaN"), "nan"),
        (Decimal("sNaN"), "nan"),
        (float("nan"), "nan"),
        (Decimal("Infinity"), "pos_inf"),
        (float("inf"), "pos_inf"),
        (Decimal("-Infinity"), "neg_inf"),
        (float("-inf"), "neg_inf"),
    ],
)
def test_convert_cell_value_preserves_special_float64_values(
    value: object, expected_kind: str
) -> None:
    converted = convert_cell_value(value, ArrowColumnType("float64"), "SCORE")

    assert isinstance(converted, float)
    if expected_kind == "nan":
        assert math.isnan(converted)
    elif expected_kind == "pos_inf":
        assert converted == float("inf")
    else:
        assert converted == float("-inf")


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
    c_null = _FakeCursor([[(None,)]])
    c_multi = _FakeCursor([[(Decimal("1"),)], [(Decimal("2"),)], []])
    c_empty = _FakeCursor([[]])
    conns = [_FakeConnection(c_null), _FakeConnection(c_multi), _FakeConnection(c_empty)]
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conns.pop(0))

    chunk = ChunkSpec("full", "full", None, None, True)
    assert adapter.get_min_max(table, "ID") == (None, None)
    assert list(adapter.read_chunk(table, cols, chunk, 1)) == [[[1]], [[2]]]
    assert list(adapter.read_chunk(table, cols, chunk, 1)) == []


def test_read_chunk_logs_single_debug_line_with_total_rows_and_binds(
    caplog: pytest.LogCaptureFixture,
) -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    cols = (ColumnSpec("ID", "NUMBER", 18, 0),)
    cur = _FakeCursor([[(Decimal("1"),), (Decimal("2"),)], [(Decimal("3"),)], []])
    logger = logging.getLogger("test.oracle.read_ok")
    adapter = OracleThinAdapter(
        creds,
        split_keys={table: "ID"},
        connection_factory=lambda: _FakeConnection(cur),
        logger=logger,
    )
    chunk = ChunkSpec("c000001", "range", 1, 10, is_final=False)
    with caplog.at_level(logging.DEBUG, logger="test.oracle.read_ok"):
        batches = list(adapter.read_chunk(table, cols, chunk, 2))

    assert len(batches) == 2
    assert len(caplog.records) == 1
    msg = caplog.records[0].getMessage()
    assert caplog.records[0].levelno == logging.DEBUG
    assert all(
        tok in msg
        for tok in (
            "rows=3",
            "elapsed=",
            'WHERE "ID" >= 1 AND "ID" < 10',
            "binds={'chunk_start': 1, 'chunk_end': 10}",
        )
    )
    assert ":chunk_start" not in msg


def test_read_chunk_logs_debug_via_finally_on_error(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _FailingFetchCursor(_FakeCursor):
        def fetchmany(self, size: int) -> list[tuple[object, ...]]:
            if self._batches:
                return super().fetchmany(size)
            raise RuntimeError("ORA-03113: eof")

    ticks = iter([1.0, 1.1, 2.0, 2.05, 3.0, 3.2])
    monkeypatch.setattr(time, "monotonic", lambda: next(ticks))
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    cols = (ColumnSpec("ID", "NUMBER", 18, 0),)
    cur = _FailingFetchCursor([[(Decimal("1"),), (Decimal("2"),)]])
    logger = logging.getLogger("test.oracle.read_err")
    adapter = OracleThinAdapter(
        creds, connection_factory=lambda: _FakeConnection(cur), logger=logger
    )
    chunk = ChunkSpec("full", "full", None, None, True)
    with (
        caplog.at_level(logging.DEBUG, logger="test.oracle.read_err"),
        pytest.raises(TransientOracleError),
    ):
        list(adapter.read_chunk(table, cols, chunk, 2))

    assert len(caplog.records) == 1
    msg = caplog.records[0].getMessage()
    assert all(tok in msg for tok in ("rows=2", "elapsed=0.3500s", "sql=SELECT", "binds={}"))


def test_metadata_queries_log_debug_without_rows_field(caplog: pytest.LogCaptureFixture) -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    conns = [
        _FakeConnection(_FakeCursor([[("ID", "NUMBER", 18, 0, "N")]])),
        _FakeConnection(_FakeCursor([[(Decimal("1"),)], [(Decimal("9"),)]])),
        _FakeConnection(_FakeCursor([[(42,)]])),
    ]
    logger = logging.getLogger("test.oracle.meta")
    adapter = OracleThinAdapter(creds, connection_factory=lambda: conns.pop(0), logger=logger)
    with caplog.at_level(logging.DEBUG, logger="test.oracle.meta"):
        adapter.list_columns(table)
        adapter.get_min_max(table, "ID")
        adapter.count_rows(table)

    assert len(caplog.records) == 4
    msgs = [r.getMessage() for r in caplog.records]
    assert all(r.levelno == logging.DEBUG for r in caplog.records)
    assert all("elapsed=" in m and "sql=" in m and "binds=" in m for m in msgs)
    assert all("rows=" not in m for m in msgs)


def test_metadata_query_logs_debug_via_finally_on_error(caplog: pytest.LogCaptureFixture) -> None:
    class _FailingExecCursor(_FakeCursor):
        def execute(self, sql: str, binds: object = None) -> None:
            raise RuntimeError("ORA-00942: table does not exist")

    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    logger = logging.getLogger("test.oracle.meta_err")
    adapter = OracleThinAdapter(
        creds, connection_factory=lambda: _FakeConnection(_FailingExecCursor([])), logger=logger
    )
    with (
        caplog.at_level(logging.DEBUG, logger="test.oracle.meta_err"),
        pytest.raises(PermanentOracleError),
    ):
        adapter.count_rows(table)

    assert len(caplog.records) == 1
    msg = caplog.records[0].getMessage()
    assert all(tok in msg for tok in ("elapsed=", "sql=SELECT COUNT(*)", "binds={}"))
    assert "rows=" not in msg


def test_oracle_adapter_skips_sql_logs_when_logger_none_or_info(
    caplog: pytest.LogCaptureFixture,
) -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    table = TableIdentifier("APP", "ORDERS")
    cols = (ColumnSpec("ID", "NUMBER", 18, 0),)
    chunk = ChunkSpec("full", "full", None, None, True)
    info_logger = logging.getLogger("test.oracle.info")
    info_logger.setLevel(logging.INFO)
    conns = [
        _FakeConnection(_FakeCursor([[("ID", "NUMBER", 18, 0, "N")]])),
        _FakeConnection(_FakeCursor([[(Decimal("1"),)]])),
        _FakeConnection(_FakeCursor([[("ID", "NUMBER", 18, 0, "N")]])),
        _FakeConnection(_FakeCursor([[(Decimal("1"),)]])),
    ]
    none_adapter = OracleThinAdapter(creds, connection_factory=lambda: conns.pop(0), logger=None)
    info_adapter = OracleThinAdapter(
        creds, connection_factory=lambda: conns.pop(0), logger=info_logger
    )
    with caplog.at_level(logging.INFO, logger="test.oracle.info"):
        none_adapter.list_columns(table)
        list(none_adapter.read_chunk(table, cols, chunk, 10))
        info_adapter.list_columns(table)
        list(info_adapter.read_chunk(table, cols, chunk, 10))

    assert caplog.records == []


def test_format_sql_for_log_formats_oracle_types_and_preserves_unknowns() -> None:
    sql = (
        "SELECT * FROM T WHERE S = :s AND TS = :ts AND D = :d "
        "AND B1 = :b1 AND B0 = :b0 AND N = :n AND U = :missing"
    )
    binds = {
        "s": "O'Reilly",
        "ts": datetime(2026, 2, 1, 10, 20, 30, 123456),
        "d": date(2026, 2, 1),
        "b1": True,
        "b0": False,
        "n": None,
    }
    formatted = _format_sql_for_log(sql, binds)
    assert formatted == (
        "SELECT * FROM T WHERE S = 'O''Reilly' "
        "AND TS = TO_TIMESTAMP('2026-02-01 10:20:30.123456', 'YYYY-MM-DD HH24:MI:SS.FF6') "
        "AND D = DATE '2026-02-01' AND B1 = 1 AND B0 = 0 AND N = NULL AND U = :missing"
    )


def test_format_sql_for_log_handles_non_mapping_and_empty_binds() -> None:
    sql = "SELECT * FROM T WHERE ID = :id"
    assert _format_sql_for_log(sql, {}) == sql
    assert _format_sql_for_log(sql, None) == sql
    assert _format_sql_for_log(sql, (1,)) == sql


def test_build_chunk_query_supports_joins_aliases_and_unprojected_split_key() -> None:
    table = TableIdentifier("APP", "ORDERS")
    cols = (
        ColumnSpec("ORDER_ID", "NUMBER", 18, 0, source_alias="O", source_name="ID"),
        ColumnSpec("CUSTOMER_NAME", "VARCHAR2", source_alias="C", source_name="NAME"),
    )
    joins = (
        JoinConfig("left", "APP", "CUSTOMERS", "C", (JoinCondition("O", "CID", "C", "ID"),)),
    )
    opts = ChunkQueryOptions(table_alias="O", joins=joins, allow_unprojected_split_key=True)
    range_sql, range_binds = build_chunk_query(
        table, cols, ChunkSpec("c000001", "range", 1, 10, False),
        split_key="CREATED_AT", query_options=opts,
    )
    null_sql, _ = build_chunk_query(
        table, cols, ChunkSpec("null", "null", None, None, False),
        split_key="CREATED_AT", query_options=opts,
    )

    assert range_sql == (
        'SELECT "O"."ID" AS "ORDER_ID", "C"."NAME" AS "CUSTOMER_NAME" '
        'FROM "APP"."ORDERS" "O" '
        'LEFT JOIN "APP"."CUSTOMERS" "C" ON "O"."CID" = "C"."ID" '
        'WHERE "O"."CREATED_AT" >= :chunk_start AND "O"."CREATED_AT" < :chunk_end'
    )
    assert range_binds == {"chunk_start": 1, "chunk_end": 10}
    assert null_sql.endswith('WHERE "O"."CREATED_AT" IS NULL')


def test_oracle_adapter_applies_joins_to_min_max_read_chunk_and_count_rows() -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    join = JoinConfig(
        "inner", "APP", "CUSTOMERS", "C", (JoinCondition("O", "CID", "C", "ID"),)
    )
    cfg = TableConfig(
        owner="APP",
        table_name="ORDERS",
        alias="O",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=10,
        joins=(join,),
        columns=(ColumnSelection("C", "NAME", "CUST_NAME"),),
    )
    c_mm = _FakeCursor([[(1,)], [(10,)]])
    c_rc = _FakeCursor([[("Alice",)], []])
    c_cnt = _FakeCursor([[(5,)]])
    conns = [_FakeConnection(c_mm), _FakeConnection(c_rc), _FakeConnection(c_cnt)]
    adapter = OracleThinAdapter(
        creds, table_configs={cfg.identifier: cfg}, connection_factory=lambda: conns.pop(0)
    )

    mm = adapter.get_min_max(cfg.identifier, "ID", range_start=1)
    rows = list(
        adapter.read_chunk(
            cfg.identifier,
            (ColumnSpec("CUST_NAME", "VARCHAR2", source_alias="C", source_name="NAME"),),
            ChunkSpec("c000001", "range", 1, 10, True),
            10,
        )
    )
    cnt = adapter.count_rows(cfg.identifier, split_key="ID", range_start=1)

    assert (mm, rows, cnt) == ((1, 10), [[["Alice"]]], 5)
    assert all('INNER JOIN "APP"."CUSTOMERS" "C"' in sql for sql, _ in c_mm.executed)
    assert len(c_mm.executed) == 2
    assert 'SELECT "C"."NAME" AS "CUST_NAME" FROM "APP"."ORDERS" "O"' in c_rc.executed[0][0]
    assert 'SELECT COUNT(*) FROM "APP"."ORDERS" "O" INNER JOIN' in c_cnt.executed[0][0]


def test_oracle_adapter_reads_data_length_and_table_stats_with_fallback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    creds = OracleCredentials(user="ro", password="pw", dsn="db:1521/orcl")
    c_cols = _FakeCursor([[("BODY", "VARCHAR2", None, None, "Y", 4000)]])
    c_stats = _FakeCursor([[(Decimal("12000"), Decimal("256"))]])
    conns: list[Any] = [_FakeConnection(c_cols), _FakeConnection(c_stats)]

    def _connect() -> Any:
        if conns:
            return conns.pop(0)
        raise RuntimeError("ORA-00942: table or view does not exist")

    adapter = OracleThinAdapter(
        creds, connection_factory=_connect, logger=logging.getLogger("test.stats")
    )
    cols = adapter.list_columns(TableIdentifier("APP", "ORDERS"))
    stats = adapter.get_table_stats(TableIdentifier("APP", "ORDERS"))
    with caplog.at_level(logging.WARNING):
        fallback = adapter.get_table_stats(TableIdentifier("APP", "NO_PRIV"))

    assert cols[0].data_length == 4000
    assert stats == TableStats(num_rows=12000, avg_row_len=256)
    assert fallback is None
    assert "using fallback" in caplog.text
