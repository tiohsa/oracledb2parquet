"""Oracle 19c Thin-mode outbound adapter for schema, MIN/MAX, and chunk extraction."""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, cast

import oracledb

from oracle2parquet.domain.chunking import BoundaryValue, ChunkSpec
from oracle2parquet.domain.config import OracleCredentials
from oracle2parquet.domain.errors import (
    InvalidTableNameError,
    PermanentOracleError,
    TransientOracleError,
)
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
) -> tuple[str, dict[str, object]]:
    """Build a parameterized SELECT query with double-quoted dictionary-verified identifiers."""
    if not columns:
        raise PermanentOracleError(f"no columns provided for table {table.qualified_name}")
    col_names = {col.name for col in columns}
    select_list = ", ".join(escape_oracle_identifier(col.name) for col in columns)
    qualified = (
        escape_oracle_identifier(table.owner) + "." + escape_oracle_identifier(table.table_name)
    )
    base_sql = " ".join(("SELECT", select_list, "FROM", qualified))

    if chunk.kind == "full":
        return base_sql, {}

    if not split_key:
        raise PermanentOracleError(f"split_key is required for {chunk.kind} chunk")
    normalized_key = split_key.strip().upper()
    if normalized_key not in col_names:
        raise PermanentOracleError(
            f"split_key {normalized_key!r} is not in verified columns of {table.qualified_name}"
        )
    escaped_key = escape_oracle_identifier(normalized_key)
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


class OracleThinAdapter:
    """python-oracledb Thin-mode adapter for schema catalog, MIN/MAX, and chunk streaming."""

    def __init__(
        self,
        credentials: OracleCredentials,
        options: OracleConnectionOptions | None = None,
        split_keys: Mapping[TableIdentifier, str] | None = None,
        stop_coordinator: StopCoordinator | None = None,
        connection_factory: Callable[[], Any] | None = None,
    ) -> None:
        self._credentials = credentials
        self._options = options or OracleConnectionOptions()
        self._split_keys = dict(split_keys) if split_keys else {}
        self._stop_coordinator = stop_coordinator
        self._connection_factory = connection_factory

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
            "SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE, NULLABLE "
            "FROM ALL_TAB_COLUMNS "
            "WHERE OWNER = :owner AND TABLE_NAME = :table_name "
            "ORDER BY COLUMN_ID"
        )
        conn = self._open_tracked_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, {"owner": table.owner, "table_name": table.table_name})
                rows = cur.fetchall()
            return tuple(
                ColumnSpec(
                    name=str(r[0]),
                    data_type=str(r[1]),
                    precision=int(r[2]) if r[2] is not None else None,
                    scale=int(r[3]) if r[3] is not None else None,
                    nullable=str(r[4]).upper() != "N",
                )
                for r in rows
            )
        except Exception as exc:
            raise classify_oracle_error(exc, self._credentials.password) from exc
        finally:
            self._close_tracked_connection(conn)

    def get_min_max(
        self,
        table: TableIdentifier,
        split_key: str,
        *,
        range_start: BoundaryValue | None = None,
        range_end: BoundaryValue | None = None,
    ) -> tuple[BoundaryValue | None, BoundaryValue | None]:
        """Query MIN and MAX of a validated split key column."""
        escaped_key = escape_oracle_identifier(split_key)
        qualified = (
            f"{escape_oracle_identifier(table.owner)}.{escape_oracle_identifier(table.table_name)}"
        )
        where_clause, binds = _build_range_where_clause(escaped_key, range_start, range_end)
        parts = ("SELECT", f"MIN({escaped_key}), MAX({escaped_key})", "FROM", qualified)
        sql = " ".join((*parts, where_clause)) if where_clause else " ".join(parts)
        conn = self._open_tracked_connection()
        try:
            with conn.cursor() as cur:
                cur.outputtypehandler = _decimal_output_type_handler
                cur.execute(sql, binds)
                row = cur.fetchone()
            if row is None or (row[0] is None and row[1] is None):
                return (None, None)
            return (self._normalize_boundary(row[0]), self._normalize_boundary(row[1]))
        except Exception as exc:
            raise classify_oracle_error(exc, self._credentials.password) from exc
        finally:
            self._close_tracked_connection(conn)

    def read_chunk(
        self,
        table: TableIdentifier,
        columns: tuple[ColumnSpec, ...],
        chunk: ChunkSpec,
        fetch_size: int,
    ) -> Iterator[Sequence[Sequence[object]]]:
        """Stream converted row batches for one chunk using an independent connection."""
        split_key = self._split_keys.get(table)
        sql, binds = build_chunk_query(table, columns, chunk, split_key=split_key)
        col_types = tuple((col.name, map_oracle_column_type(col)) for col in columns)
        conn = self._open_tracked_connection()
        try:
            with conn.cursor() as cur:
                cur.arraysize = fetch_size
                cur.outputtypehandler = _decimal_output_type_handler
                cur.execute(sql, binds)
                while True:
                    raw_rows = cur.fetchmany(fetch_size)
                    if not raw_rows:
                        break
                    yield [
                        [
                            convert_cell_value(cell, col_type, col_name)
                            for cell, (col_name, col_type) in zip(row, col_types, strict=True)
                        ]
                        for row in raw_rows
                    ]
        except Exception as exc:
            raise classify_oracle_error(exc, self._credentials.password) from exc
        finally:
            self._close_tracked_connection(conn)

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
        qualified = (
            f"{escape_oracle_identifier(table.owner)}.{escape_oracle_identifier(table.table_name)}"
        )
        binds: dict[str, object] = {}
        where_clause = ""
        if range_start is not None or range_end is not None:
            if not split_key:
                raise PermanentOracleError(
                    "split_key is required when range_start or range_end is specified"
                )
            escaped_key = escape_oracle_identifier(split_key)
            where_clause, binds = _build_range_where_clause(
                escaped_key, range_start, range_end, include_null=include_null_chunk
            )
        parts = ("SELECT", "COUNT(*)", "FROM", qualified)
        sql = " ".join((*parts, where_clause)) if where_clause else " ".join(parts)
        conn = self._open_tracked_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, binds)
                row = cur.fetchone()
            return int(row[0]) if row is not None else 0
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
        if isinstance(raw, datetime):
            return _convert_timestamp(raw, "SPLIT_KEY")
        if isinstance(raw, date):
            return _convert_timestamp(raw, "SPLIT_KEY")
        if isinstance(raw, Decimal):
            return _convert_int64(raw, "SPLIT_KEY")
        if isinstance(raw, int) and not isinstance(raw, bool):
            return raw
        return cast(BoundaryValue, _convert_int64(raw, "SPLIT_KEY"))
