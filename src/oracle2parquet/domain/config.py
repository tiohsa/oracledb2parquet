"""Domain configuration models and redacted Oracle credentials."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Literal, TypeGuard, TypeVar

from oracle2parquet.domain.errors import ConfigurationError
from oracle2parquet.domain.schema import TableIdentifier, validate_sql_identifier

ExtractionMode = Literal["full", "chunked"]
SplitKeyType = Literal["int", "datetime"]
LogLevel = Literal["DEBUG", "INFO", "WARN", "ERROR"]
JoinType = Literal["inner", "left"]

MIN_PARALLELISM = 1
MAX_PARALLELISM = 4
DEFAULT_OUTPUT_DIR = Path("/var/lib/oracle2parquet/output")
DEFAULT_STATE_DB_PATH = Path("/var/lib/oracle2parquet/state.db")
DEFAULT_DISK_FREE_THRESHOLD_BYTES = 50 * 1024 * 1024 * 1024
DEFAULT_MAX_BATCH_BYTES = 64 * 1024 * 1024
DEFAULT_MAX_PART_BYTES = 200 * 1024 * 1024
DEFAULT_MAX_PART_ROWS = 1_000_000
DEFAULT_FETCH_SIZE = 10_000
DEFAULT_BATCH_ROWS = 100_000
DEFAULT_MAX_CHUNKS = 10_000
DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_BACKOFF_SECONDS = 5.0
DEFAULT_LOG_MAX_BYTES = 50 * 1024 * 1024
DEFAULT_LOG_BACKUP_COUNT = 5
_QUALIFIED_PARTS_COUNT = 2


@dataclass(frozen=True, slots=True)
class OracleCredentials:
    """Database credentials loaded from environment variables with password redaction."""

    user: str
    password: str
    dsn: str

    def __post_init__(self) -> None:
        if not self.user.strip():
            raise ConfigurationError("ORACLE_USER must not be empty")
        if not self.password:
            raise ConfigurationError("ORACLE_PASSWORD must not be empty")
        if not self.dsn.strip():
            raise ConfigurationError("ORACLE_DSN must not be empty")

    def __repr__(self) -> str:
        return (
            f"OracleCredentials(user={self.user!r}, password='[REDACTED]', dsn={self.dsn!r})"
        )

    def __str__(self) -> str:
        return self.__repr__()


_BoundT = TypeVar("_BoundT", int, datetime)


def _is_strict_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_positive_int(value: int, name: str) -> None:
    if not _is_strict_int(value) or value <= 0:
        raise ConfigurationError(f"{name} must be a positive integer")


def _validate_non_negative_int(value: int, name: str) -> None:
    if not _is_strict_int(value) or value < 0:
        raise ConfigurationError(f"{name} must be non-negative")


def _validate_int_boundary(table: TableConfig, value: object, field_name: str) -> int:
    if not _is_strict_int(value):
        raise ConfigurationError(
            f"table {table.full_name}: int split_key requires integer {field_name}"
        )
    return value


def _validate_datetime_boundary(table: TableConfig, value: object, field_name: str) -> datetime:
    if isinstance(value, date) and not isinstance(value, datetime):
        normalized = datetime(value.year, value.month, value.day)
        object.__setattr__(table, field_name, normalized)
        return normalized
    if not isinstance(value, datetime):
        raise ConfigurationError(
            f"table {table.full_name}: datetime split_key requires datetime {field_name}"
        )
    if value.tzinfo is not None:
        raise ConfigurationError(
            f"table {table.full_name}: {field_name} must be a naive datetime"
        )
    return value


def _validate_range_bounds(
    table: TableConfig,
    validator: Callable[[TableConfig, object, str], _BoundT],
) -> None:
    start = (
        validator(table, table.range_start, "range_start")
        if table.range_start is not None
        else None
    )
    end = (
        validator(table, table.range_end, "range_end")
        if table.range_end is not None
        else None
    )
    if start is not None and end is not None and start > end:
        raise ConfigurationError(
            f"table {table.full_name}: range_start must be less than or equal to range_end"
        )


def _validate_int_chunk_options(table: TableConfig) -> None:
    if not _is_strict_int(table.chunk_width):
        raise ConfigurationError(
            f"table {table.full_name}: int split_key requires integer chunk_width"
        )
    if table.chunk_width <= 0:
        raise ConfigurationError(
            f"table {table.full_name}: chunk_width must be positive"
        )
    _validate_range_bounds(table, _validate_int_boundary)


def _validate_datetime_chunk_options(table: TableConfig) -> None:
    if not isinstance(table.chunk_width, timedelta) or table.chunk_width <= timedelta(0):
        raise ConfigurationError(
            f"table {table.full_name}: datetime split_key requires positive timedelta"
        )
    _validate_range_bounds(table, _validate_datetime_boundary)


def _validate_chunked_options(table: TableConfig) -> None:
    if not table.split_key:
        raise ConfigurationError(
            f"table {table.full_name}: chunked mode requires split_key"
        )
    if table.split_key_type == "int":
        _validate_int_chunk_options(table)
        return
    if table.split_key_type == "datetime":
        _validate_datetime_chunk_options(table)
        return
    raise ConfigurationError(
        f"table {table.full_name}: chunked mode requires split_key_type ('int' or 'datetime')"
    )


def _validate_full_options(table: TableConfig, qualified_name: str) -> None:
    if table.include_null_chunk:
        raise ConfigurationError(
            f"table {qualified_name}: include_null_chunk requires chunked mode"
        )
    if table.range_start is not None or table.range_end is not None:
        raise ConfigurationError(
            f"table {qualified_name}: range_start/range_end requires chunked mode"
        )


@dataclass(frozen=True, slots=True)
class JoinCondition:
    """Equality predicate between two aliased table columns in a JOIN ON clause."""

    left_alias: str
    left_column: str
    right_alias: str
    right_column: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "left_alias", validate_sql_identifier(self.left_alias, "left join alias")
        )
        object.__setattr__(
            self, "left_column", validate_sql_identifier(self.left_column, "left join column")
        )
        object.__setattr__(
            self, "right_alias", validate_sql_identifier(self.right_alias, "right join alias")
        )
        object.__setattr__(
            self, "right_column", validate_sql_identifier(self.right_column, "right join column")
        )


@dataclass(frozen=True, slots=True)
class JoinConfig:
    """Structured INNER/LEFT JOIN specification against the primary table or prior joins."""

    join_type: JoinType
    owner: str
    table_name: str
    alias: str
    on: tuple[JoinCondition, ...]

    def __post_init__(self) -> None:
        if self.join_type not in ("inner", "left"):
            raise ConfigurationError(f"unsupported join type {self.join_type!r}")
        ident = TableIdentifier(owner=self.owner, table_name=self.table_name)
        object.__setattr__(self, "owner", ident.owner)
        object.__setattr__(self, "table_name", ident.table_name)
        object.__setattr__(self, "alias", validate_sql_identifier(self.alias, "join alias"))
        if not self.on:
            raise ConfigurationError(f"join {self.alias!r} requires at least one ON condition")
        for cond in self.on:
            if cond.right_alias != self.alias:
                raise ConfigurationError(
                    f"join {self.alias!r}: right_alias must match join alias, "
                    f"got {cond.right_alias!r}"
                )

    @property
    def identifier(self) -> TableIdentifier:
        """Return validated TableIdentifier for the joined table."""
        return TableIdentifier(owner=self.owner, table_name=self.table_name)


@dataclass(frozen=True, slots=True)
class ColumnSelection:
    """Projected column specification with optional source alias and output rename."""

    source_alias: str | None
    source_column: str
    output_name: str

    def __post_init__(self) -> None:
        if self.source_alias is not None:
            object.__setattr__(
                self,
                "source_alias",
                validate_sql_identifier(self.source_alias, "column source alias"),
            )
        object.__setattr__(
            self, "source_column", validate_sql_identifier(self.source_column, "source column")
        )
        object.__setattr__(
            self, "output_name", validate_sql_identifier(self.output_name, "output column")
        )


def _validate_joins(table: TableConfig) -> set[str]:
    defined_aliases: set[str] = {table.effective_alias}
    for join in table.joins:
        if join.alias in defined_aliases:
            raise ConfigurationError(
                f"table {table.full_name}: duplicate table alias {join.alias!r}"
            )
        for cond in join.on:
            if cond.left_alias not in defined_aliases:
                raise ConfigurationError(
                    f"table {table.full_name}: join {join.alias!r} references undefined "
                    f"or forward alias {cond.left_alias!r}"
                )
        defined_aliases.add(join.alias)
    return defined_aliases


def _validate_columns(table: TableConfig, defined_aliases: set[str]) -> None:
    seen_outputs: set[str] = set()
    for col in table.columns:
        if col.source_alias is not None and col.source_alias not in defined_aliases:
            raise ConfigurationError(
                f"table {table.full_name}: column {col.output_name!r} references "
                f"undefined alias {col.source_alias!r}"
            )
        if col.output_name in seen_outputs:
            raise ConfigurationError(
                f"table {table.full_name}: duplicate output column name {col.output_name!r}"
            )
        seen_outputs.add(col.output_name)


def _normalize_split_key(raw_key: str, effective_alias: str, qualified_name: str) -> str:
    if "." in raw_key:
        parts = raw_key.split(".")
        if len(parts) != _QUALIFIED_PARTS_COUNT or not parts[0].strip() or not parts[1].strip():
            raise ConfigurationError(
                f"table {qualified_name}: invalid qualified split_key {raw_key!r}"
            )
        alias_part = validate_sql_identifier(parts[0], "split_key alias")
        if alias_part != effective_alias:
            raise ConfigurationError(
                f"table {qualified_name}: split_key must reference main table alias "
                f"{effective_alias!r}, got {alias_part!r}"
            )
        return validate_sql_identifier(parts[1], "split_key")
    stripped = raw_key.strip().upper()
    if not stripped:
        raise ConfigurationError(f"table {qualified_name}: split_key cannot be blank")
    return validate_sql_identifier(stripped, "split_key")


@dataclass(frozen=True, slots=True)
class TableConfig:
    """Per-table extraction configuration."""

    owner: str
    table_name: str
    enabled: bool = True
    mode: ExtractionMode = "full"
    split_key: str | None = None
    split_key_type: SplitKeyType | None = None
    chunk_width: int | timedelta | None = None
    range_start: int | datetime | None = None
    range_end: int | datetime | None = None
    include_null_chunk: bool = False
    verify_count: bool = False
    fetch_size: int | None = None
    batch_rows: int | None = None
    alias: str | None = None
    columns: tuple[ColumnSelection, ...] = ()
    joins: tuple[JoinConfig, ...] = ()

    def __post_init__(self) -> None:
        ident = TableIdentifier(owner=self.owner, table_name=self.table_name)
        object.__setattr__(self, "owner", ident.owner)
        object.__setattr__(self, "table_name", ident.table_name)
        if self.alias is not None:
            object.__setattr__(self, "alias", validate_sql_identifier(self.alias, "table alias"))
        defined_aliases = _validate_joins(self)
        _validate_columns(self, defined_aliases)
        if self.split_key is not None:
            normalized_key = _normalize_split_key(
                self.split_key, self.effective_alias, ident.qualified_name
            )
            object.__setattr__(self, "split_key", normalized_key)
        if self.mode == "chunked":
            _validate_chunked_options(self)
        elif self.mode == "full":
            _validate_full_options(self, ident.qualified_name)
        else:
            raise ConfigurationError(f"table {ident.qualified_name}: invalid mode {self.mode!r}")
        if self.fetch_size is not None:
            _validate_positive_int(self.fetch_size, "fetch_size")
        if self.batch_rows is not None:
            _validate_positive_int(self.batch_rows, "batch_rows")

    @property
    def effective_alias(self) -> str:
        """Return explicit table alias or default uppercase table_name."""
        return self.alias or self.table_name

    @property
    def identifier(self) -> TableIdentifier:
        """Return validated TableIdentifier."""
        return TableIdentifier(owner=self.owner, table_name=self.table_name)

    @property
    def full_name(self) -> str:
        """Return 'OWNER.TABLE_NAME'."""
        return f"{self.owner}.{self.table_name}"


def _validate_parallelism(parallelism: int) -> None:
    if not _is_strict_int(parallelism) or not (MIN_PARALLELISM <= parallelism <= MAX_PARALLELISM):
        raise ConfigurationError(
            f"parallelism must be between {MIN_PARALLELISM} and {MAX_PARALLELISM}"
        )


def _validate_unique_tables(tables: tuple[TableConfig, ...]) -> None:
    seen: set[TableIdentifier] = set()
    for table in tables:
        ident = table.identifier
        if ident in seen:
            raise ConfigurationError(f"duplicate table configuration: {ident.qualified_name}")
        seen.add(ident)


@dataclass(frozen=True, slots=True)
class AppConfig:
    """Global application configuration loaded from TOML."""

    output_dir: Path = DEFAULT_OUTPUT_DIR
    state_db_path: Path = DEFAULT_STATE_DB_PATH
    parallelism: int = 1
    fetch_size: int = DEFAULT_FETCH_SIZE
    batch_rows: int = DEFAULT_BATCH_ROWS
    max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES
    max_part_bytes: int = DEFAULT_MAX_PART_BYTES
    max_part_rows: int = DEFAULT_MAX_PART_ROWS
    disk_free_threshold_bytes: int = DEFAULT_DISK_FREE_THRESHOLD_BYTES
    max_chunks: int = DEFAULT_MAX_CHUNKS
    max_retries: int = DEFAULT_MAX_RETRIES
    retry_backoff_seconds: float = DEFAULT_RETRY_BACKOFF_SECONDS
    log_level: LogLevel = "INFO"
    log_file: Path | None = None
    log_max_bytes: int = DEFAULT_LOG_MAX_BYTES
    log_backup_count: int = DEFAULT_LOG_BACKUP_COUNT
    tables: tuple[TableConfig, ...] = ()

    def __post_init__(self) -> None:
        _validate_parallelism(self.parallelism)
        _validate_positive_int(self.fetch_size, "fetch_size")
        _validate_positive_int(self.batch_rows, "batch_rows")
        _validate_positive_int(self.max_batch_bytes, "max_batch_bytes")
        _validate_positive_int(self.max_part_bytes, "max_part_bytes")
        _validate_positive_int(self.max_part_rows, "max_part_rows")
        _validate_positive_int(self.max_chunks, "max_chunks")
        _validate_non_negative_int(self.disk_free_threshold_bytes, "disk_free_threshold_bytes")
        _validate_non_negative_int(self.max_retries, "max_retries")
        if self.retry_backoff_seconds < 0:
            raise ConfigurationError("retry_backoff_seconds must be non-negative")
        if self.log_level not in ("DEBUG", "INFO", "WARN", "ERROR"):
            raise ConfigurationError(f"unsupported log_level {self.log_level!r}")
        _validate_non_negative_int(self.log_max_bytes, "log_max_bytes")
        _validate_non_negative_int(self.log_backup_count, "log_backup_count")
        if self.log_max_bytes > 0 and self.log_backup_count == 0:
            raise ConfigurationError(
                "log_backup_count must be at least 1 when log_max_bytes > 0"
            )
        _validate_unique_tables(self.tables)

    def effective_fetch_size(self, table: TableConfig) -> int:
        """Return table-specific fetch_size override or global default."""
        return table.fetch_size if table.fetch_size is not None else self.fetch_size

    def effective_batch_rows(self, table: TableConfig) -> int:
        """Return table-specific batch_rows override or global default."""
        return table.batch_rows if table.batch_rows is not None else self.batch_rows
