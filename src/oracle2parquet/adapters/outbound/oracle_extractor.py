"""Oracle 19c Thin-mode outbound adapter for schema, MIN/MAX, and chunk extraction."""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, TypedDict, Unpack, cast

import oracledb

from oracle2parquet.domain.chunking import BoundaryValue, ChunkSpec
from oracle2parquet.domain.config import JoinConfig, OracleCredentials, TableConfig
from oracle2parquet.domain.errors import (
    InvalidTableNameError,
    PermanentOracleError,
    TransientOracleError,
)
from oracle2parquet.domain.recommendation import TableStats
from oracle2parquet.domain.schema import (
    ArrowColumnType,
    ColumnSpec,
    TableIdentifier,
    map_oracle_column_type,
)
from oracle2parquet.infrastructure.signals import StopCoordinator

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1

_FORBIDDEN_SQL_IDENT_CHARS = frozenset({'"', "\x00", "\n", "\r", ";", "."})
_TRANSIENT_ERROR_CODES: frozenset[str] = frozenset(
    {
        "ORA-03113",
        "ORA-03114",
        "ORA-03135",
        "ORA-12170",
        "ORA-12514",
        "ORA-12541",
        "ORA-01013",
        "DPY-4011",
        "DPY-6005",
    }
)
_CODE_RE = re.compile(r"\b(?:ORA|DPY)-\d{4,5}\b")
_BIND_PARAM_RE = re.compile(r":([A-Za-z_][A-Za-z0-9_]*)")


def _format_bind_value(val: object) -> str:
    try:
        if val is None:
            formatted = "NULL"
        elif isinstance(val, bool):
            formatted = "1" if val else "0"
        elif isinstance(val, (int, float, Decimal)):
            formatted = str(val)
        elif isinstance(val, datetime):
            formatted = (
                f"TO_TIMESTAMP('{val.strftime('%Y-%m-%d %H:%M:%S.%f')}', "
                "'YYYY-MM-DD HH24:MI:SS.FF6')"
            )
        elif isinstance(val, date):
            formatted = f"DATE '{val.strftime('%Y-%m-%d')}'"
        elif isinstance(val, str):
            escaped = val.replace("'", "''")
            formatted = f"'{escaped}'"
        else:
            formatted = repr(val)
    except Exception:
        return repr(val)
    return formatted


def _format_sql_for_log(sql: str, binds: object) -> str:
    if not isinstance(binds, Mapping) or not binds:
        return sql

    def _replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in binds:
            return match.group(0)
        return _format_bind_value(binds[name])

    return _BIND_PARAM_RE.sub(_replace, sql)


@dataclass(frozen=True, slots=True)
class OracleConnectionOptions:
    """Connection security and timeout options for python-oracledb Thin mode."""

    tcp_connect_timeout: float = 30.0
    call_timeout_ms: int = 0
    ssl_server_dn_match: bool | None = None
    wallet_location: str | None = None
    wallet_password: str | None = None


def escape_oracle_identifier(name: str) -> str:
    """Validate and double-quote an Oracle SQL identifier."""
    normalized = name.strip().upper()
    if not normalized:
        raise InvalidTableNameError("SQL identifier must not be empty")
    if any(ch in _FORBIDDEN_SQL_IDENT_CHARS for ch in normalized) or "--" in normalized:
        raise InvalidTableNameError(f"invalid SQL identifier {name!r}")
    return f'"{normalized}"'


@dataclass(frozen=True, slots=True)
class ChunkQueryOptions:
    """Optional JOIN and split-key projection settings for chunk SQL generation."""

    table_alias: str | None = None
    joins: tuple[JoinConfig, ...] = ()
    allow_unprojected_split_key: bool = False


def _escape_qualified_table(table: TableIdentifier) -> str:
    return f"{escape_oracle_identifier(table.owner)}.{escape_oracle_identifier(table.table_name)}"


def _build_from_clause(
    table: TableIdentifier,
    table_alias: str | None = None,
    joins: tuple[JoinConfig, ...] = (),
) -> str:
    qualified = _escape_qualified_table(table)
    if not joins:
        return qualified
    main_alias = escape_oracle_identifier(table_alias or table.table_name)
    clauses = [f"{qualified} {main_alias}"]
    for join in joins:
        keyword = "INNER JOIN" if join.join_type == "inner" else "LEFT JOIN"
        join_table = _escape_qualified_table(join.identifier)
        join_alias = escape_oracle_identifier(join.alias)
        on_preds = " AND ".join(
            f"{escape_oracle_identifier(c.left_alias)}.{escape_oracle_identifier(c.left_column)}"
            f" = "
            f"{escape_oracle_identifier(c.right_alias)}.{escape_oracle_identifier(c.right_column)}"
            for c in join.on
        )
        clauses.append(f"{keyword} {join_table} {join_alias} ON {on_preds}")
    return " ".join(clauses)


def _build_select_sql(projection: str, from_clause: str, where_clause: str = "") -> str:
    parts = ("SELECT", projection, "FROM", from_clause)
    return " ".join((*parts, where_clause)) if where_clause else " ".join(parts)


def _format_column_expr(col: ColumnSpec) -> str:
    src_name = col.source_name or col.name
    col_expr = escape_oracle_identifier(src_name)
    if col.source_alias is not None:
        col_expr = f"{escape_oracle_identifier(col.source_alias)}.{col_expr}"
    if col.name != src_name:
        return f"{col_expr} AS {escape_oracle_identifier(col.name)}"
    return col_expr


def _build_projection_list(columns: tuple[ColumnSpec, ...]) -> str:
    return ", ".join(_format_column_expr(col) for col in columns)


def _escape_split_key(
    split_key: str,
    table: TableIdentifier,
    table_alias: str | None = None,
    joins: tuple[JoinConfig, ...] = (),
) -> str:
    escaped_col = escape_oracle_identifier(split_key)
    if not joins:
        return escaped_col
    return f"{escape_oracle_identifier(table_alias or table.table_name)}.{escaped_col}"


def _build_range_where_clause(
    escaped_key: str,
    range_start: BoundaryValue | None,
    range_end: BoundaryValue | None,
    *,
    include_null: bool = False,
) -> tuple[str, dict[str, object]]:
    predicates: list[str] = []
    binds: dict[str, object] = {}
    if range_start is not None:
        predicates.append(f"{escaped_key} >= :range_start")
        binds["range_start"] = range_start
    if range_end is not None:
        predicates.append(f"{escaped_key} <= :range_end")
        binds["range_end"] = range_end
    if not predicates:
        return "", binds
    range_pred = " AND ".join(predicates)
    if include_null:
        return f"WHERE ({range_pred}) OR {escaped_key} IS NULL", binds
    return f"WHERE {range_pred}", binds


def build_chunk_query(
    table: TableIdentifier,
    columns: tuple[ColumnSpec, ...],
    chunk: ChunkSpec,
    split_key: str | None = None,
    *,
    query_options: ChunkQueryOptions | None = None,
) -> tuple[str, dict[str, object]]:
    """Build a parameterized SELECT query with double-quoted dictionary-verified identifiers."""
    if not columns:
        raise PermanentOracleError(f"no columns provided for table {table.qualified_name}")
    opts = query_options or ChunkQueryOptions()
    select_list = _build_projection_list(columns)
    from_clause = _build_from_clause(table, opts.table_alias, opts.joins)
    base_sql = _build_select_sql(select_list, from_clause)

    if chunk.kind == "full":
        return base_sql, {}

    if not split_key:
        raise PermanentOracleError(f"split_key is required for {chunk.kind} chunk")
    normalized_key = split_key.strip().upper()
    if not opts.allow_unprojected_split_key:
        source_names = {col.source_name or col.name for col in columns}
        if normalized_key not in source_names:
            raise PermanentOracleError(
                f"split_key {normalized_key!r} is not in verified columns of {table.qualified_name}"
            )
    escaped_key = _escape_split_key(normalized_key, table, opts.table_alias, opts.joins)
    if chunk.kind == "null":
        return f"{base_sql} WHERE {escaped_key} IS NULL", {}

    op = "<=" if chunk.is_final else "<"
    return (
        f"{base_sql} WHERE {escaped_key} >= :chunk_start AND {escaped_key} {op} :chunk_end",
        {"chunk_start": chunk.start, "chunk_end": chunk.end},
    )


def _convert_int64(value: object, col_name: str) -> int:
    if isinstance(value, (bool, float)):
        raise PermanentOracleError(
            f"column {col_name!r}: float/bool not allowed for int64 conversion"
        )
    if isinstance(value, Decimal):
        if not value.is_finite() or value != value.to_integral_value():
            raise PermanentOracleError(
                f"column {col_name!r}: non-integer Decimal {value} for int64"
            )
        int_val = int(value)
    elif isinstance(value, int):
        int_val = value
    else:
        raise PermanentOracleError(
            f"column {col_name!r}: unexpected value type {type(value).__name__} for int64"
        )
    if int_val < INT64_MIN or int_val > INT64_MAX:
        raise PermanentOracleError(f"column {col_name!r}: int64 overflow for value {int_val}")
    return int_val


def _convert_float64(value: object, col_name: str) -> float:
    if isinstance(value, bool):
        raise PermanentOracleError(
            f"column {col_name!r}: bool not allowed for float64 conversion"
        )
    if isinstance(value, float):
        return value
    if isinstance(value, (Decimal, int)):
        if isinstance(value, Decimal) and value.is_nan():
            return float("nan")
        try:
            return float(value)
        except OverflowError as exc:
            raise PermanentOracleError(
                f"column {col_name!r}: float64 overflow for value {value}"
            ) from exc
    raise PermanentOracleError(
        f"column {col_name!r}: unexpected value type {type(value).__name__} for float64"
    )


def _convert_decimal128(value: object, col_type: ArrowColumnType, col_name: str) -> Decimal:
    if isinstance(value, (bool, float)):
        raise PermanentOracleError(
            f"column {col_name!r}: float/bool not allowed for decimal128 conversion"
        )
    if isinstance(value, Decimal):
        dec = value
    elif isinstance(value, int):
        dec = Decimal(value)
    else:
        raise PermanentOracleError(
            f"column {col_name!r}: unexpected value type {type(value).__name__} for decimal128"
        )
    if not dec.is_finite():
        raise PermanentOracleError(f"column {col_name!r}: non-finite Decimal {dec}")
    if col_type.precision is not None and col_type.scale is not None:
        max_int_digits = col_type.precision - col_type.scale
        limit = Decimal(10) ** max_int_digits
        if abs(dec) >= limit:
            raise PermanentOracleError(
                f"column {col_name!r}: decimal128({col_type.precision}, {col_type.scale}) overflow"
            )
        exponent = dec.as_tuple().exponent
        if isinstance(exponent, int) and exponent < -col_type.scale:
            raise PermanentOracleError(
                f"column {col_name!r}: decimal128 scale overflow for value {dec}"
            )
    return dec


def _convert_timestamp(value: object, col_name: str) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, date):
        dt = datetime(value.year, value.month, value.day)
    else:
        raise PermanentOracleError(
            f"column {col_name!r}: unexpected value type {type(value).__name__} for timestamp"
        )
    if dt.year < 1:
        raise PermanentOracleError(f"column {col_name!r}: BC date (< 0001-01-01) is not supported")
    if dt.tzinfo is not None:
        raise PermanentOracleError(f"column {col_name!r}: timezone-aware timestamp not supported")
    return dt


def _convert_string(value: object, col_name: str) -> str:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            raise PermanentOracleError(
                f"column {col_name!r}: invalid UTF-8 byte sequence"
            ) from exc
    if isinstance(value, str):
        try:
            value.encode("utf-8", errors="strict")
        except UnicodeEncodeError as exc:
            raise PermanentOracleError(
                f"column {col_name!r}: invalid UTF-8 string value"
            ) from exc
        return value
    raise PermanentOracleError(
        f"column {col_name!r}: unexpected value type {type(value).__name__} for string"
    )


def convert_cell_value(value: object, col_type: ArrowColumnType, col_name: str) -> object:
    """Strictly convert one Oracle cell value according to SPEC.md 6.3."""
    if value is None:
        return None
    if col_type.kind == "int64":
        return _convert_int64(value, col_name)
    if col_type.kind == "float64":
        return _convert_float64(value, col_name)
    if col_type.kind == "decimal128":
        return _convert_decimal128(value, col_type, col_name)
    if col_type.kind == "timestamp_us":
        return _convert_timestamp(value, col_name)
    return _convert_string(value, col_name)


def classify_oracle_error(
    exc: Exception, secret_to_redact: str | None = None
) -> TransientOracleError | PermanentOracleError:
    """Classify an Oracle/network exception as transient (retryable) or permanent."""
    if isinstance(exc, TransientOracleError):
        return exc
    if isinstance(exc, PermanentOracleError):
        return exc
    raw_msg = str(exc)
    if secret_to_redact:
        raw_msg = raw_msg.replace(secret_to_redact, "[REDACTED]")
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return TransientOracleError(f"transient network error: {raw_msg}")
    codes = _CODE_RE.findall(raw_msg.upper())
    if any(code in _TRANSIENT_ERROR_CODES for code in codes):
        return TransientOracleError(f"transient Oracle error: {raw_msg}")
    return PermanentOracleError(f"permanent Oracle error: {raw_msg}")


def _decimal_output_type_handler(
    cursor: Any,
    metadata: Any,
) -> Any:
    if metadata.type_code is oracledb.DB_TYPE_NUMBER:
        return cursor.var(Decimal, arraysize=cursor.arraysize)
    return None


_DATA_LENGTH_COL_INDEX = 5


def _row_to_column_spec(row: Sequence[object]) -> ColumnSpec:
    raw_len = row[_DATA_LENGTH_COL_INDEX] if len(row) > _DATA_LENGTH_COL_INDEX else None
    return ColumnSpec(
        name=str(row[0]),
        data_type=str(row[1]),
        precision=int(row[2]) if isinstance(row[2], (int, Decimal)) else None,
        scale=int(row[3]) if isinstance(row[3], (int, Decimal)) else None,
        nullable=str(row[4]).upper() != "N",
        data_length=int(raw_len) if isinstance(raw_len, (int, Decimal)) else None,
    )


def _convert_batch(
    raw_rows: Sequence[Sequence[object]],
    col_types: tuple[tuple[str, ArrowColumnType], ...],
) -> list[list[object]]:
    return [
        [
            convert_cell_value(cell, col_type, col_name)
            for cell, (col_name, col_type) in zip(row, col_types, strict=True)
        ]
        for row in raw_rows
    ]


class _OracleAdapterOptions(TypedDict, total=False):
    options: OracleConnectionOptions | None
    split_keys: Mapping[TableIdentifier, str] | None
    table_configs: Mapping[TableIdentifier, TableConfig] | None
    stop_coordinator: StopCoordinator | None
    connection_factory: Callable[[], Any] | None
    logger: logging.Logger | None


class OracleThinAdapter:
    """python-oracledb Thin-mode adapter for schema catalog, MIN/MAX, and chunk streaming."""

    def __init__(
        self,
        credentials: OracleCredentials,
        **kwargs: Unpack[_OracleAdapterOptions],
    ) -> None:
        self._credentials = credentials
        self._options = kwargs.get("options") or OracleConnectionOptions()
        split_keys = kwargs.get("split_keys")
        self._split_keys = dict(split_keys) if split_keys else {}
        table_configs = kwargs.get("table_configs")
        self._table_configs = dict(table_configs) if table_configs else {}
        self._stop_coordinator = kwargs.get("stop_coordinator")
        self._connection_factory = kwargs.get("connection_factory")
        self._logger = kwargs.get("logger")

    def _table_query_options(self, table: TableIdentifier) -> ChunkQueryOptions:
        cfg = self._table_configs.get(table)
        if cfg is None:
            return ChunkQueryOptions()
        return ChunkQueryOptions(
            table_alias=cfg.effective_alias,
            joins=cfg.joins,
            allow_unprojected_split_key=bool(cfg.columns),
        )

    def _table_split_key(self, table: TableIdentifier) -> str | None:
        cfg = self._table_configs.get(table)
        if cfg is not None and cfg.split_key is not None:
            return cfg.split_key
        return self._split_keys.get(table)

    def _build_chunk_sql(
        self,
        table: TableIdentifier,
        columns: tuple[ColumnSpec, ...],
        chunk: ChunkSpec,
    ) -> tuple[str, dict[str, object]]:
        return build_chunk_query(
            table,
            columns,
            chunk,
            split_key=self._table_split_key(table),
            query_options=self._table_query_options(table),
        )

    def _log_sql(
        self,
        sql: str,
        binds: object,
        elapsed: float,
        *,
        rows: int | None = None,
    ) -> None:
        if self._logger is None or not self._logger.isEnabledFor(logging.DEBUG):
            return
        formatted_sql = _format_sql_for_log(sql, binds)
        if rows is None:
            self._logger.debug(
                "oracle_sql elapsed=%.4fs sql=%s binds=%r", elapsed, formatted_sql, binds
            )
            return
        self._logger.debug(
            "oracle_sql elapsed=%.4fs rows=%d sql=%s binds=%r",
            elapsed,
            rows,
            formatted_sql,
            binds,
        )

    def _connect(self) -> Any:
        if self._connection_factory is not None:
            return self._connection_factory()
        kwargs: dict[str, Any] = {
            "user": self._credentials.user,
            "password": self._credentials.password,
            "dsn": self._credentials.dsn,
            "tcp_connect_timeout": self._options.tcp_connect_timeout,
        }
        if self._options.ssl_server_dn_match is not None:
            kwargs["ssl_server_dn_match"] = self._options.ssl_server_dn_match
        if self._options.wallet_location is not None:
            kwargs["wallet_location"] = self._options.wallet_location
        if self._options.wallet_password is not None:
            kwargs["wallet_password"] = self._options.wallet_password
        conn = oracledb.connect(**kwargs)
        if self._options.call_timeout_ms > 0:
            conn.call_timeout = self._options.call_timeout_ms
        return conn

    def list_columns(self, table: TableIdentifier) -> tuple[ColumnSpec, ...]:
        """Query ALL_TAB_COLUMNS filtered strictly by OWNER and TABLE_NAME."""
        sql = (
            "SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE, NULLABLE, DATA_LENGTH "
            "FROM ALL_TAB_COLUMNS "
            "WHERE OWNER = :owner AND TABLE_NAME = :table_name "
            "ORDER BY COLUMN_ID"
        )
        binds: dict[str, object] = {"owner": table.owner, "table_name": table.table_name}
        with self._managed_connection() as conn, conn.cursor() as cursor:
            started = time.monotonic()
            try:
                cursor.execute(sql, binds)
                rows = cursor.fetchall()
            finally:
                self._log_sql(sql, binds, time.monotonic() - started)
            return tuple(_row_to_column_spec(row) for row in rows)

    def get_table_stats(self, table: TableIdentifier) -> TableStats | None:
        """Query optional NUM_ROWS and AVG_ROW_LEN from ALL_TABLES, or None on fallback."""
        sql = (
            "SELECT NUM_ROWS, AVG_ROW_LEN "
            "FROM ALL_TABLES "
            "WHERE OWNER = :owner AND TABLE_NAME = :table_name"
        )
        binds: dict[str, object] = {"owner": table.owner, "table_name": table.table_name}
        try:
            with self._managed_connection() as conn, conn.cursor() as cursor:
                started = time.monotonic()
                try:
                    cursor.execute(sql, binds)
                    row = cursor.fetchone()
                finally:
                    self._log_sql(sql, binds, time.monotonic() - started)
        except Exception as exc:
            if self._logger is not None:
                self._logger.warning(
                    "failed to query ALL_TABLES stats for %s; using fallback: %s",
                    table.qualified_name,
                    exc,
                )
            return None
        if row is None:
            return None
        num_rows = int(row[0]) if isinstance(row[0], (int, Decimal)) else None
        avg_row_len = int(row[1]) if isinstance(row[1], (int, Decimal)) else None
        if num_rows is None and avg_row_len is None:
            return None
        return TableStats(num_rows=num_rows, avg_row_len=avg_row_len)

    def _fetch_scalar_boundary(
        self, cursor: Any, sql: str, binds: dict[str, object]
    ) -> object | None:
        started = time.monotonic()
        try:
            cursor.execute(sql, binds)
            row = cursor.fetchone()
        finally:
            self._log_sql(sql, binds, time.monotonic() - started)
        return None if row is None else row[0]

    def get_min_max(
        self,
        table: TableIdentifier,
        split_key: str,
        *,
        range_start: BoundaryValue | None = None,
        range_end: BoundaryValue | None = None,
    ) -> tuple[BoundaryValue | None, BoundaryValue | None]:
        """Query MIN and MAX of a validated split key column as separate SELECT statements."""
        opts = self._table_query_options(table)
        escaped_key = _escape_split_key(split_key, table, opts.table_alias, opts.joins)
        where_clause, binds = _build_range_where_clause(escaped_key, range_start, range_end)
        from_clause = _build_from_clause(table, opts.table_alias, opts.joins)
        min_sql = _build_select_sql(f"MIN({escaped_key})", from_clause, where_clause)
        max_sql = _build_select_sql(f"MAX({escaped_key})", from_clause, where_clause)
        with self._managed_connection() as conn, conn.cursor() as cursor:
            cursor.outputtypehandler = _decimal_output_type_handler
            raw_min = self._fetch_scalar_boundary(cursor, min_sql, binds)
            if raw_min is None:
                return (None, None)
            raw_max = self._fetch_scalar_boundary(cursor, max_sql, binds)
        if raw_max is None:
            raise PermanentOracleError(
                f"MAX({split_key}) returned NULL after non-NULL MIN for "
                f"{table.owner}.{table.table_name}"
            )
        return (self._normalize_boundary(raw_min), self._normalize_boundary(raw_max))

    def read_chunk(
        self,
        table: TableIdentifier,
        columns: tuple[ColumnSpec, ...],
        chunk: ChunkSpec,
        fetch_size: int,
    ) -> Iterator[Sequence[Sequence[object]]]:
        """Stream converted row batches for one chunk using an independent connection."""
        sql, binds = self._build_chunk_sql(table, columns, chunk)
        col_types = tuple((col.name, map_oracle_column_type(col)) for col in columns)
        with self._managed_connection() as conn, conn.cursor() as cursor:
            cursor.arraysize = fetch_size
            cursor.outputtypehandler = _decimal_output_type_handler
            oracle_elapsed = 0.0
            total_rows = 0
            try:
                t0 = time.monotonic()
                try:
                    cursor.execute(sql, binds)
                finally:
                    oracle_elapsed += time.monotonic() - t0
                while True:
                    t0 = time.monotonic()
                    try:
                        raw_rows = cursor.fetchmany(fetch_size)
                    finally:
                        oracle_elapsed += time.monotonic() - t0
                    if not raw_rows:
                        break
                    total_rows += len(raw_rows)
                    yield _convert_batch(raw_rows, col_types)
            finally:
                self._log_sql(sql, binds, oracle_elapsed, rows=total_rows)

    def count_rows(
        self,
        table: TableIdentifier,
        *,
        split_key: str | None = None,
        range_start: BoundaryValue | None = None,
        range_end: BoundaryValue | None = None,
        include_null_chunk: bool = False,
    ) -> int:
        """Execute exact SELECT COUNT(*) for the table or configured extraction range."""
        opts = self._table_query_options(table)
        binds: dict[str, object] = {}
        where_clause = ""
        if range_start is not None or range_end is not None:
            if not split_key:
                raise PermanentOracleError(
                    "split_key is required when range_start or range_end is specified"
                )
            escaped_key = _escape_split_key(split_key, table, opts.table_alias, opts.joins)
            where_clause, binds = _build_range_where_clause(
                escaped_key, range_start, range_end, include_null=include_null_chunk
            )
        from_clause = _build_from_clause(table, opts.table_alias, opts.joins)
        sql = _build_select_sql("COUNT(*)", from_clause, where_clause)
        with self._managed_connection() as conn, conn.cursor() as cursor:
            started = time.monotonic()
            try:
                cursor.execute(sql, binds)
                row = cursor.fetchone()
            finally:
                self._log_sql(sql, binds, time.monotonic() - started)
        return int(row[0]) if row is not None else 0

    @contextmanager
    def _managed_connection(self) -> Iterator[Any]:
        conn = self._open_tracked_connection()
        try:
            yield conn
        except Exception as exc:
            raise classify_oracle_error(exc, self._credentials.password) from exc
        finally:
            self._close_tracked_connection(conn)

    def _open_tracked_connection(self) -> Any:
        conn = self._connect()
        if self._stop_coordinator is not None:
            self._stop_coordinator.register_connection(conn)
        return conn

    def _close_tracked_connection(self, conn: Any) -> None:
        if self._stop_coordinator is not None:
            self._stop_coordinator.unregister_connection(conn)
        try:
            conn.close()
        except Exception:
            return

    @staticmethod
    def _normalize_boundary(raw: object) -> BoundaryValue:
        if isinstance(raw, date):
            return _convert_timestamp(raw, "SPLIT_KEY")
        if isinstance(raw, int) and not isinstance(raw, bool):
            return raw
        return cast(BoundaryValue, _convert_int64(raw, "SPLIT_KEY"))
