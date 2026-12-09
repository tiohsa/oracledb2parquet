"""Oracle schema value objects and deterministic Parquet/Arrow type mapping."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

from oracle2parquet.domain.errors import InvalidTableNameError, UnsupportedOracleTypeError

INT64_MAX_PRECISION = 18
DECIMAL128_MAX_PRECISION = 38
FLOAT_MAX_PRECISION = 126
MAX_SUPPORTED_TIMESTAMP_SCALE = 6

_QUALIFIED_PARTS_COUNT = 2
_TIMESTAMP_RE = re.compile(r"^TIMESTAMP(?:\((\d+)\))?$")
_STRING_ORACLE_TYPES: frozenset[str] = frozenset({"VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"})
_FORBIDDEN_IDENTIFIER_CHARS = frozenset({".", '"', "\x00", "\n", "\r", ";"})

ArrowTypeKind = Literal["int64", "float64", "decimal128", "timestamp_us", "string"]


def validate_sql_identifier(raw: str, label: str) -> str:
    """Validate and uppercase-normalize an Oracle SQL identifier part."""
    normalized = raw.strip().upper()
    if not normalized:
        raise InvalidTableNameError(f"{label} must not be empty")
    if any(ch in _FORBIDDEN_IDENTIFIER_CHARS for ch in normalized) or "--" in normalized:
        raise InvalidTableNameError(f"{label} {raw!r} contains forbidden characters")
    return normalized


@dataclass(frozen=True, slots=True)
class TableIdentifier:
    """Validated uppercase schema-qualified Oracle table identifier."""

    owner: str
    table_name: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "owner", validate_sql_identifier(self.owner, "owner"))
        object.__setattr__(
            self, "table_name", validate_sql_identifier(self.table_name, "table name")
        )

    @classmethod
    def parse(cls, qualified_name: str) -> TableIdentifier:
        """Parse an 'OWNER.TABLE_NAME' string into a TableIdentifier."""
        parts = qualified_name.strip().split(".")
        if len(parts) != _QUALIFIED_PARTS_COUNT:
            raise InvalidTableNameError(
                f"table identifier {qualified_name!r} must be in 'OWNER.TABLE_NAME' format"
            )
        return cls(owner=parts[0], table_name=parts[1])

    @property
    def qualified_name(self) -> str:
        """Return 'OWNER.TABLE_NAME'."""
        return f"{self.owner}.{self.table_name}"

    @property
    def file_prefix(self) -> str:
        """Return 'OWNER_TABLE_NAME' for output file naming."""
        return f"{self.owner}_{self.table_name}"


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    """Immutable column metadata from Oracle ALL_TAB_COLUMNS."""

    name: str
    data_type: str
    precision: int | None = None
    scale: int | None = None
    nullable: bool = True
    source_alias: str | None = None
    source_name: str | None = None
    data_length: int | None = None

    def __post_init__(self) -> None:
        normalized_name = validate_sql_identifier(self.name, "column name")
        normalized_type = self.data_type.strip().upper()
        if not normalized_type:
            raise UnsupportedOracleTypeError(f"empty Oracle data type on column {self.name!r}")
        object.__setattr__(self, "name", normalized_name)
        object.__setattr__(self, "data_type", normalized_type)
        if self.source_alias is not None:
            object.__setattr__(
                self, "source_alias", validate_sql_identifier(self.source_alias, "table alias")
            )
        if self.source_name is not None:
            object.__setattr__(
                self,
                "source_name",
                validate_sql_identifier(self.source_name, "source column name"),
            )


@dataclass(frozen=True, slots=True)
class ArrowColumnType:
    """Deterministic Arrow/Parquet logical column type."""

    kind: ArrowTypeKind
    precision: int | None = None
    scale: int | None = None

    @property
    def logical_name(self) -> str:
        """Return canonical string representation matching SPEC.md."""
        if self.kind == "decimal128":
            return f"decimal128({self.precision}, {self.scale})"
        if self.kind == "timestamp_us":
            return "timestamp[us]"
        return self.kind


def _map_number_column(column: ColumnSpec) -> ArrowColumnType:
    precision = column.precision
    scale = column.scale

    if precision is None and scale == 0:
        return ArrowColumnType(kind="decimal128", precision=DECIMAL128_MAX_PRECISION, scale=0)

    if precision is None or scale is None:
        raise UnsupportedOracleTypeError(
            f"unbounded NUMBER without precision/scale on column {column.name!r}"
        )

    if precision < 1 or precision > DECIMAL128_MAX_PRECISION:
        raise UnsupportedOracleTypeError(
            f"unsupported NUMBER precision {precision} on column {column.name!r}"
        )

    if scale < 0 or scale > precision:
        raise UnsupportedOracleTypeError(
            f"unsupported NUMBER({precision}, {scale}) scale on column {column.name!r}"
        )

    if scale == 0 and precision <= INT64_MAX_PRECISION:
        return ArrowColumnType(kind="int64")

    return ArrowColumnType(kind="decimal128", precision=precision, scale=scale)


def _map_float_column(column: ColumnSpec) -> ArrowColumnType:
    if column.scale is not None:
        raise UnsupportedOracleTypeError(
            f"unsupported FLOAT scale {column.scale} on column {column.name!r}"
        )
    if column.precision is not None and (
        column.precision < 1 or column.precision > FLOAT_MAX_PRECISION
    ):
        raise UnsupportedOracleTypeError(
            f"unsupported FLOAT precision {column.precision} on column {column.name!r}"
        )
    return ArrowColumnType(kind="float64")


def map_oracle_column_type(column: ColumnSpec) -> ArrowColumnType:
    """Map an Oracle ColumnSpec to a deterministic ArrowColumnType per SPEC.md 6.3."""
    dtype = column.data_type

    if dtype == "NUMBER":
        return _map_number_column(column)

    if dtype == "FLOAT":
        return _map_float_column(column)

    if dtype == "DATE":
        return ArrowColumnType(kind="timestamp_us")

    ts_match = _TIMESTAMP_RE.match(dtype)
    if ts_match is not None:
        raw_scale = ts_match.group(1)
        ts_scale = int(raw_scale) if raw_scale is not None else 6
        if ts_scale <= MAX_SUPPORTED_TIMESTAMP_SCALE:
            return ArrowColumnType(kind="timestamp_us")
        raise UnsupportedOracleTypeError(
            f"unsupported Oracle type {dtype!r} on column {column.name!r}"
        )

    if dtype in _STRING_ORACLE_TYPES:
        return ArrowColumnType(kind="string")

    raise UnsupportedOracleTypeError(
        f"unsupported Oracle type {dtype!r} on column {column.name!r}"
    )
