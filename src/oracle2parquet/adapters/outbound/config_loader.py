"""TOML application configuration and environment variable credentials loader."""

from __future__ import annotations

import os
import re
import tomllib
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, TypeGuard, cast

from oracle2parquet.domain.config import (
    DEFAULT_BATCH_ROWS,
    DEFAULT_DISK_FREE_THRESHOLD_BYTES,
    DEFAULT_FETCH_SIZE,
    DEFAULT_LOG_BACKUP_COUNT,
    DEFAULT_LOG_MAX_BYTES,
    DEFAULT_MAX_BATCH_BYTES,
    DEFAULT_MAX_CHUNKS,
    DEFAULT_MAX_PART_BYTES,
    DEFAULT_MAX_PART_ROWS,
    DEFAULT_MAX_RETRIES,
    DEFAULT_OUTPUT_DIR,
    DEFAULT_RETRY_BACKOFF_SECONDS,
    DEFAULT_STATE_DB_PATH,
    AppConfig,
    ColumnSelection,
    ExtractionMode,
    JoinCondition,
    JoinConfig,
    JoinType,
    LogLevel,
    OracleCredentials,
    SplitKeyType,
    TableConfig,
)
from oracle2parquet.domain.errors import ConfigurationError
from oracle2parquet.domain.ports import ConfigLoaderPort

_FORBIDDEN_CREDENTIAL_KEYS: frozenset[str] = frozenset(
    {
        "oracle_user",
        "oracle_password",
        "oracle_dsn",
        "password",
        "db_password",
        "dsn",
        "user",
        "username",
        "credentials",
    }
)
_ALLOWED_TOP_KEYS: frozenset[str] = frozenset({"global", "tables"})
_ALLOWED_GLOBAL_KEYS: frozenset[str] = frozenset(
    {
        "output_dir",
        "state_db_path",
        "parallelism",
        "fetch_size",
        "batch_rows",
        "max_batch_bytes",
        "max_part_bytes",
        "max_part_rows",
        "disk_free_threshold_bytes",
        "max_chunks",
        "max_retries",
        "retry_backoff_seconds",
        "log_level",
        "log_file",
        "log_max_bytes",
        "log_backup_count",
    }
)
_ALLOWED_TABLE_KEYS: frozenset[str] = frozenset(
    {
        "owner",
        "table_name",
        "alias",
        "enabled",
        "mode",
        "split_key",
        "split_key_type",
        "chunk_width",
        "range_start",
        "range_end",
        "include_null_chunk",
        "verify_count",
        "fetch_size",
        "batch_rows",
        "columns",
        "joins",
    }
)
_ALLOWED_COLUMN_KEYS: frozenset[str] = frozenset({"source", "alias"})
_ALLOWED_JOIN_KEYS: frozenset[str] = frozenset({"type", "owner", "table_name", "alias", "on"})
_ALLOWED_JOIN_ON_KEYS: frozenset[str] = frozenset({"left", "right"})
_QUALIFIED_PARTS_COUNT = 2
_DURATION_RE = re.compile(r"^(\d+)([dhms])$")
_DURATION_UNITS: dict[str, str] = {"d": "days", "h": "hours", "m": "minutes", "s": "seconds"}
_KIB = 1024
_MIB = _KIB * 1024
_GIB = _MIB * 1024
_TIB = _GIB * 1024
_SIZE_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*(b|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)$")
_BYTE_SIZE_UNITS: dict[str, int] = {
    "b": 1,
    "k": _KIB,
    "kb": _KIB,
    "kib": _KIB,
    "m": _MIB,
    "mb": _MIB,
    "mib": _MIB,
    "g": _GIB,
    "gb": _GIB,
    "gib": _GIB,
    "t": _TIB,
    "tb": _TIB,
    "tib": _TIB,
}
_COUNT_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*(k|m|g)$")
_COUNT_UNITS: dict[str, int] = {"k": 1_000, "m": 1_000_000, "g": 1_000_000_000}


def _is_strict_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_allowed_keys(
    section: Mapping[str, Any], allowed: frozenset[str], context: str
) -> None:
    unknown = set(section.keys()) - allowed
    if unknown:
        raise ConfigurationError(f"unknown {context} config keys: {sorted(unknown)}")


def _reject_embedded_credentials(node: Any) -> None:
    if isinstance(node, dict):
        for key, value in node.items():
            if isinstance(key, str) and key.strip().lower() in _FORBIDDEN_CREDENTIAL_KEYS:
                raise ConfigurationError(
                    f"credentials must not be stored in TOML config (forbidden key {key!r})"
                )
            _reject_embedded_credentials(value)
    elif isinstance(node, list):
        for item in node:
            _reject_embedded_credentials(item)


def _parse_scaled_int(
    raw_value: Any,
    field_name: str,
    pattern: re.Pattern[str],
    units: Mapping[str, int],
    example_hint: str,
) -> int:
    if _is_strict_int(raw_value):
        return raw_value
    if isinstance(raw_value, str):
        match = pattern.match(raw_value.strip().lower())
        if match is None:
            raise ConfigurationError(
                f"invalid {field_name} {raw_value!r}; expected an integer or {example_hint}"
            )
        return int(Decimal(match.group(1)) * units[match.group(2)])
    raise ConfigurationError(f"{field_name} must be an integer or {example_hint}")


def _parse_byte_size(raw_value: Any, field_name: str) -> int:
    return _parse_scaled_int(
        raw_value,
        field_name,
        _SIZE_RE,
        _BYTE_SIZE_UNITS,
        "byte size string (e.g. '10MB', '1.5G', '50GiB')",
    )


def _parse_count_size(raw_value: Any, field_name: str) -> int:
    return _parse_scaled_int(
        raw_value,
        field_name,
        _COUNT_RE,
        _COUNT_UNITS,
        "count string (e.g. '10K', '1.5M', '1G')",
    )


def _parse_datetime_chunk_width(raw_width: Any) -> timedelta:
    if _is_strict_int(raw_width):
        return timedelta(seconds=raw_width)
    if isinstance(raw_width, str):
        match = _DURATION_RE.match(raw_width.strip().lower())
        if match is None:
            raise ConfigurationError(
                f"invalid datetime chunk_width {raw_width!r}; expected e.g. '1d', '6h', '30m'"
            )
        amount = int(match.group(1))
        unit = _DURATION_UNITS[match.group(2)]
        return timedelta(**{unit: amount})
    raise ConfigurationError(
        "datetime chunk_width must be a duration string or integer seconds"
    )


def _parse_chunk_width(
    raw_width: Any, split_key_type: SplitKeyType | None
) -> int | timedelta | None:
    if raw_width is None:
        return None
    if split_key_type == "datetime":
        return _parse_datetime_chunk_width(raw_width)
    return _parse_count_size(raw_width, "int chunk_width")


def _parse_datetime_boundary(raw_value: Any, field_name: str) -> datetime:
    if isinstance(raw_value, datetime):
        parsed_dt = raw_value
    elif isinstance(raw_value, date):
        return datetime(raw_value.year, raw_value.month, raw_value.day)
    elif isinstance(raw_value, str):
        try:
            parsed_dt = datetime.fromisoformat(raw_value.strip())
        except ValueError as exc:
            raise ConfigurationError(
                f"invalid ISO-8601 datetime for {field_name}: {raw_value!r}"
            ) from exc
    else:
        raise ConfigurationError(
            f"datetime {field_name} must be a date, datetime, or ISO-8601 string"
        )
    if parsed_dt.tzinfo is not None:
        raise ConfigurationError(f"datetime {field_name} must not include a timezone")
    return parsed_dt


def _parse_range_boundary(
    raw_value: Any, split_key_type: SplitKeyType | None, field_name: str
) -> Any:
    if raw_value is None:
        return None
    if split_key_type == "int":
        if _is_strict_int(raw_value):
            return raw_value
        raise ConfigurationError(f"int {field_name} must be an integer")
    if split_key_type == "datetime":
        return _parse_datetime_boundary(raw_value, field_name)
    return raw_value


def _parse_qualified_ref(
    raw: Any, context: str, *, require_alias: bool
) -> tuple[str | None, str]:
    if not isinstance(raw, str):
        raise ConfigurationError(f"{context} must be a string")
    if "." in raw:
        parts = raw.split(".")
        if len(parts) != _QUALIFIED_PARTS_COUNT or not parts[0].strip() or not parts[1].strip():
            raise ConfigurationError(f"{context} {raw!r} must be in 'ALIAS.COLUMN' format")
        return parts[0], parts[1]
    if require_alias:
        raise ConfigurationError(f"{context} {raw!r} must be in 'ALIAS.COLUMN' format")
    return None, raw


def _parse_column_entry(raw_item: Any) -> ColumnSelection:
    if isinstance(raw_item, str):
        source_alias, source_col = _parse_qualified_ref(
            raw_item, "column entry", require_alias=False
        )
        return ColumnSelection(
            source_alias=source_alias, source_column=source_col, output_name=source_col
        )
    if isinstance(raw_item, dict):
        _validate_allowed_keys(raw_item, _ALLOWED_COLUMN_KEYS, "column")
        source_alias, source_col = _parse_qualified_ref(
            raw_item.get("source"), "column.source", require_alias=False
        )
        out_alias = raw_item.get("alias")
        if out_alias is not None and not isinstance(out_alias, str):
            raise ConfigurationError("column.alias must be a string")
        output_name = out_alias if out_alias is not None else source_col
        return ColumnSelection(
            source_alias=source_alias, source_column=source_col, output_name=output_name
        )
    raise ConfigurationError("each columns entry must be a string or TOML table")


def _parse_columns(raw_columns: Any) -> tuple[ColumnSelection, ...]:
    if raw_columns is None:
        return ()
    if not isinstance(raw_columns, list) or not raw_columns:
        raise ConfigurationError("columns must be a non-empty list")
    return tuple(_parse_column_entry(item) for item in raw_columns)


def _parse_join_condition(raw_cond: Any) -> JoinCondition:
    if not isinstance(raw_cond, dict):
        raise ConfigurationError("each join.on entry must be a TOML table")
    _validate_allowed_keys(raw_cond, _ALLOWED_JOIN_ON_KEYS, "join.on")
    left_alias, left_col = _parse_qualified_ref(
        raw_cond.get("left"), "join.on.left", require_alias=True
    )
    right_alias, right_col = _parse_qualified_ref(
        raw_cond.get("right"), "join.on.right", require_alias=True
    )
    return JoinCondition(
        left_alias=cast(str, left_alias),
        left_column=left_col,
        right_alias=cast(str, right_alias),
        right_column=right_col,
    )


def _parse_join_entry(raw_join: Any) -> JoinConfig:
    if not isinstance(raw_join, dict):
        raise ConfigurationError("each joins entry must be a TOML table")
    _validate_allowed_keys(raw_join, _ALLOWED_JOIN_KEYS, "join")
    raw_type = raw_join.get("type")
    if not isinstance(raw_type, str) or raw_type.strip().lower() not in ("inner", "left"):
        raise ConfigurationError(f"invalid join type {raw_type!r}; expected 'inner' or 'left'")
    join_type = cast(JoinType, raw_type.strip().lower())
    owner = raw_join.get("owner")
    table_name = raw_join.get("table_name")
    alias = raw_join.get("alias")
    if not isinstance(owner, str) or not isinstance(table_name, str) or not isinstance(alias, str):
        raise ConfigurationError("join entry requires string 'owner', 'table_name', and 'alias'")
    raw_on = raw_join.get("on")
    if not isinstance(raw_on, list) or not raw_on:
        raise ConfigurationError("join.on must be a non-empty list")
    return JoinConfig(
        join_type=join_type,
        owner=owner,
        table_name=table_name,
        alias=alias,
        on=tuple(_parse_join_condition(cond) for cond in raw_on),
    )


def _parse_joins(raw_joins: Any) -> tuple[JoinConfig, ...]:
    if raw_joins is None:
        return ()
    if not isinstance(raw_joins, list):
        raise ConfigurationError("joins must be a list of TOML tables")
    return tuple(_parse_join_entry(item) for item in raw_joins)


def _parse_table_identity(entry: Mapping[str, Any]) -> tuple[str, str, str | None]:
    owner = entry.get("owner")
    table_name = entry.get("table_name")
    if not isinstance(owner, str) or not isinstance(table_name, str):
        raise ConfigurationError("table entry requires string 'owner' and 'table_name'")
    raw_alias = entry.get("alias")
    if raw_alias is not None and not isinstance(raw_alias, str):
        raise ConfigurationError("table alias must be a string")
    return owner, table_name, raw_alias


def _parse_literal_option(
    raw_value: Any,
    allowed: tuple[str, ...],
    label: str,
    *,
    allow_none: bool = False,
) -> str | None:
    if raw_value is None and allow_none:
        return None
    if raw_value not in allowed:
        raise ConfigurationError(f"invalid {label} {raw_value!r}")
    return cast(str, raw_value)


def _parse_table_entry(entry: Any) -> TableConfig:
    if not isinstance(entry, dict):
        raise ConfigurationError("each [[tables]] entry must be a TOML table")
    _validate_allowed_keys(entry, _ALLOWED_TABLE_KEYS, "table")
    owner, table_name, alias = _parse_table_identity(entry)
    mode = cast(
        ExtractionMode,
        _parse_literal_option(entry.get("mode", "full"), ("full", "chunked"), "table mode"),
    )
    split_key_type = cast(
        SplitKeyType | None,
        _parse_literal_option(
            entry.get("split_key_type"), ("int", "datetime"), "split_key_type", allow_none=True
        ),
    )

    raw_fetch_size = entry.get("fetch_size")
    raw_batch_rows = entry.get("batch_rows")

    return TableConfig(
        owner=owner,
        table_name=table_name,
        alias=alias,
        enabled=bool(entry.get("enabled", True)),
        mode=mode,
        split_key=entry.get("split_key"),
        split_key_type=split_key_type,
        chunk_width=_parse_chunk_width(entry.get("chunk_width"), split_key_type),
        range_start=_parse_range_boundary(
            entry.get("range_start"), split_key_type, "range_start"
        ),
        range_end=_parse_range_boundary(entry.get("range_end"), split_key_type, "range_end"),
        include_null_chunk=bool(entry.get("include_null_chunk", False)),
        verify_count=bool(entry.get("verify_count", False)),
        fetch_size=(
            _parse_count_size(raw_fetch_size, "fetch_size")
            if raw_fetch_size is not None
            else None
        ),
        batch_rows=(
            _parse_count_size(raw_batch_rows, "batch_rows")
            if raw_batch_rows is not None
            else None
        ),
        columns=_parse_columns(entry.get("columns")),
        joins=_parse_joins(entry.get("joins")),
    )


def _parse_log_level(raw: Any) -> LogLevel:
    if not isinstance(raw, str):
        raise ConfigurationError("log_level must be a string")
    upper = raw.strip().upper()
    if upper not in ("DEBUG", "INFO", "WARN", "ERROR"):
        raise ConfigurationError(f"unsupported log_level {raw!r}")
    return cast(Literal["DEBUG", "INFO", "WARN", "ERROR"], upper)


def _parse_global_section(raw_global: Any) -> dict[str, Any]:
    if not isinstance(raw_global, dict):
        raise ConfigurationError("[global] section must be a TOML table")
    _validate_allowed_keys(raw_global, _ALLOWED_GLOBAL_KEYS, "[global]")
    return raw_global


def _load_toml_dict(config_path: Path) -> dict[str, Any]:
    try:
        raw_bytes = config_path.read_bytes()
    except OSError as exc:
        raise ConfigurationError(f"failed to read config file {config_path}: {exc}") from exc

    try:
        return tomllib.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise ConfigurationError(f"invalid TOML in {config_path}: {exc}") from exc


def _build_app_config(
    global_cfg: Mapping[str, Any], tables: tuple[TableConfig, ...]
) -> AppConfig:
    log_file_raw = global_cfg.get("log_file")
    if log_file_raw is not None and not isinstance(log_file_raw, str):
        raise ConfigurationError("log_file must be a path string")
    log_file = Path(log_file_raw) if isinstance(log_file_raw, str) else None

    return AppConfig(
        output_dir=Path(global_cfg.get("output_dir", DEFAULT_OUTPUT_DIR)),
        state_db_path=Path(global_cfg.get("state_db_path", DEFAULT_STATE_DB_PATH)),
        parallelism=global_cfg.get("parallelism", 1),
        fetch_size=_parse_count_size(
            global_cfg.get("fetch_size", DEFAULT_FETCH_SIZE), "fetch_size"
        ),
        batch_rows=_parse_count_size(
            global_cfg.get("batch_rows", DEFAULT_BATCH_ROWS), "batch_rows"
        ),
        max_batch_bytes=_parse_byte_size(
            global_cfg.get("max_batch_bytes", DEFAULT_MAX_BATCH_BYTES), "max_batch_bytes"
        ),
        max_part_bytes=_parse_byte_size(
            global_cfg.get("max_part_bytes", DEFAULT_MAX_PART_BYTES), "max_part_bytes"
        ),
        max_part_rows=_parse_count_size(
            global_cfg.get("max_part_rows", DEFAULT_MAX_PART_ROWS), "max_part_rows"
        ),
        disk_free_threshold_bytes=_parse_byte_size(
            global_cfg.get("disk_free_threshold_bytes", DEFAULT_DISK_FREE_THRESHOLD_BYTES),
            "disk_free_threshold_bytes",
        ),
        max_chunks=_parse_count_size(
            global_cfg.get("max_chunks", DEFAULT_MAX_CHUNKS), "max_chunks"
        ),
        max_retries=global_cfg.get("max_retries", DEFAULT_MAX_RETRIES),
        retry_backoff_seconds=float(
            global_cfg.get("retry_backoff_seconds", DEFAULT_RETRY_BACKOFF_SECONDS)
        ),
        log_level=_parse_log_level(global_cfg.get("log_level", "INFO")),
        log_file=log_file,
        log_max_bytes=_parse_byte_size(
            global_cfg.get("log_max_bytes", DEFAULT_LOG_MAX_BYTES), "log_max_bytes"
        ),
        log_backup_count=global_cfg.get("log_backup_count", DEFAULT_LOG_BACKUP_COUNT),
        tables=tables,
    )


def validate_toml_content(raw_toml: str) -> AppConfig:
    """Parse, validate, and build AppConfig from a TOML string."""
    try:
        parsed = tomllib.loads(raw_toml)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigurationError(f"invalid TOML content: {exc}") from exc
    _reject_embedded_credentials(parsed)
    _validate_allowed_keys(parsed, _ALLOWED_TOP_KEYS, "top-level")

    global_cfg = _parse_global_section(parsed.get("global", {}))
    raw_tables = parsed.get("tables", [])
    if not isinstance(raw_tables, list):
        raise ConfigurationError("'tables' must be an array of tables ([[tables]])")

    tables = tuple(_parse_table_entry(entry) for entry in raw_tables)
    return _build_app_config(global_cfg, tables)


class TomlConfigLoader(ConfigLoaderPort):
    """Load AppConfig from a TOML file and OracleCredentials from environment variables."""

    def __init__(self, env: Mapping[str, str] | None = None) -> None:
        self._env = env

    def load_app_config(self, config_path: Path) -> AppConfig:
        """Read, validate, and build AppConfig from a TOML file."""
        parsed = _load_toml_dict(config_path)
        _reject_embedded_credentials(parsed)
        _validate_allowed_keys(parsed, _ALLOWED_TOP_KEYS, "top-level")

        global_cfg = _parse_global_section(parsed.get("global", {}))
        raw_tables = parsed.get("tables", [])
        if not isinstance(raw_tables, list):
            raise ConfigurationError("'tables' must be an array of tables ([[tables]])")

        tables = tuple(_parse_table_entry(entry) for entry in raw_tables)
        return _build_app_config(global_cfg, tables)

    def load_credentials(self) -> OracleCredentials:
        """Load ORACLE_USER, ORACLE_PASSWORD, and ORACLE_DSN from environment variables."""
        source = self._env if self._env is not None else os.environ
        missing = [
            key
            for key in ("ORACLE_USER", "ORACLE_PASSWORD", "ORACLE_DSN")
            if not source.get(key)
        ]
        if missing:
            raise ConfigurationError(
                f"missing required environment variable(s): {', '.join(missing)}"
            )
        return OracleCredentials(
            user=source["ORACLE_USER"],
            password=source["ORACLE_PASSWORD"],
            dsn=source["ORACLE_DSN"],
        )
