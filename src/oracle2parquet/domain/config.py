"""Domain configuration models and redacted Oracle credentials."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Literal

from oracle2parquet.domain.errors import ConfigurationError
from oracle2parquet.domain.schema import TableIdentifier

ExtractionMode = Literal["full", "chunked"]
SplitKeyType = Literal["int", "datetime"]
LogLevel = Literal["DEBUG", "INFO", "WARN", "ERROR"]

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


def _validate_positive_int(value: int, name: str) -> None:
    if isinstance(value, bool) or value <= 0:
        raise ConfigurationError(f"{name} must be a positive integer")


def _validate_int_boundary(table: TableConfig, value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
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


def _validate_chunked_options(table: TableConfig) -> None:
    if not table.split_key:
        raise ConfigurationError(
            f"table {table.full_name}: chunked mode requires split_key"
        )
    if table.split_key_type not in ("int", "datetime"):
        raise ConfigurationError(
            f"table {table.full_name}: chunked mode requires split_key_type ('int' or 'datetime')"
        )
    if table.split_key_type == "int":
        if not isinstance(table.chunk_width, int) or isinstance(table.chunk_width, bool):
            raise ConfigurationError(
                f"table {table.full_name}: int split_key requires integer chunk_width"
            )
        if table.chunk_width <= 0:
            raise ConfigurationError(
                f"table {table.full_name}: chunk_width must be positive"
            )
        start_int = (
            _validate_int_boundary(table, table.range_start, "range_start")
            if table.range_start is not None
            else None
        )
        end_int = (
            _validate_int_boundary(table, table.range_end, "range_end")
            if table.range_end is not None
            else None
        )
        if start_int is not None and end_int is not None and start_int > end_int:
            raise ConfigurationError(
                f"table {table.full_name}: range_start must be less than or equal to range_end"
            )
    else:
        if not isinstance(table.chunk_width, timedelta) or table.chunk_width <= timedelta(0):
            raise ConfigurationError(
                f"table {table.full_name}: datetime split_key requires positive timedelta"
            )
        start_dt = (
            _validate_datetime_boundary(table, table.range_start, "range_start")
            if table.range_start is not None
            else None
        )
        end_dt = (
            _validate_datetime_boundary(table, table.range_end, "range_end")
            if table.range_end is not None
            else None
        )
        if start_dt is not None and end_dt is not None and start_dt > end_dt:
            raise ConfigurationError(
                f"table {table.full_name}: range_start must be less than or equal to range_end"
            )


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

    def __post_init__(self) -> None:
        ident = TableIdentifier(owner=self.owner, table_name=self.table_name)
        object.__setattr__(self, "owner", ident.owner)
        object.__setattr__(self, "table_name", ident.table_name)
        if self.split_key is not None:
            normalized_key = self.split_key.strip().upper()
            if not normalized_key:
                raise ConfigurationError(f"table {ident.qualified_name}: split_key cannot be blank")
            object.__setattr__(self, "split_key", normalized_key)
        if self.mode == "chunked":
            _validate_chunked_options(self)
        elif self.mode == "full":
            if self.include_null_chunk:
                raise ConfigurationError(
                    f"table {ident.qualified_name}: include_null_chunk requires chunked mode"
                )
            if self.range_start is not None or self.range_end is not None:
                raise ConfigurationError(
                    f"table {ident.qualified_name}: range_start/range_end requires chunked mode"
                )
        else:
            raise ConfigurationError(f"table {ident.qualified_name}: invalid mode {self.mode!r}")
        if self.fetch_size is not None:
            _validate_positive_int(self.fetch_size, "fetch_size")
        if self.batch_rows is not None:
            _validate_positive_int(self.batch_rows, "batch_rows")

    @property
    def identifier(self) -> TableIdentifier:
        """Return validated TableIdentifier."""
        return TableIdentifier(owner=self.owner, table_name=self.table_name)

    @property
    def full_name(self) -> str:
        """Return 'OWNER.TABLE_NAME'."""
        return f"{self.owner}.{self.table_name}"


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
    tables: tuple[TableConfig, ...] = ()

    def __post_init__(self) -> None:
        if (
            isinstance(self.parallelism, bool)
            or self.parallelism < MIN_PARALLELISM
            or self.parallelism > MAX_PARALLELISM
        ):
            raise ConfigurationError(
                f"parallelism must be between {MIN_PARALLELISM} and {MAX_PARALLELISM}"
            )
        _validate_positive_int(self.fetch_size, "fetch_size")
        _validate_positive_int(self.batch_rows, "batch_rows")
        _validate_positive_int(self.max_batch_bytes, "max_batch_bytes")
        _validate_positive_int(self.max_part_bytes, "max_part_bytes")
        _validate_positive_int(self.max_part_rows, "max_part_rows")
        _validate_positive_int(self.max_chunks, "max_chunks")
        if isinstance(self.disk_free_threshold_bytes, bool) or self.disk_free_threshold_bytes < 0:
            raise ConfigurationError("disk_free_threshold_bytes must be non-negative")
        if isinstance(self.max_retries, bool) or self.max_retries < 0:
            raise ConfigurationError("max_retries must be non-negative")
        if self.retry_backoff_seconds < 0:
            raise ConfigurationError("retry_backoff_seconds must be non-negative")
        if self.log_level not in ("DEBUG", "INFO", "WARN", "ERROR"):
            raise ConfigurationError(f"unsupported log_level {self.log_level!r}")
        seen: set[TableIdentifier] = set()
        for table in self.tables:
            ident = table.identifier
            if ident in seen:
                raise ConfigurationError(f"duplicate table configuration: {ident.qualified_name}")
            seen.add(ident)

    def effective_fetch_size(self, table: TableConfig) -> int:
        """Return table-specific fetch_size override or global default."""
        return table.fetch_size if table.fetch_size is not None else self.fetch_size

    def effective_batch_rows(self, table: TableConfig) -> int:
        """Return table-specific batch_rows override or global default."""
        return table.batch_rows if table.batch_rows is not None else self.batch_rows
