"""Domain entities, value objects, and port protocols for the golden reference example."""

from dataclasses import dataclass
from typing import Protocol

from oracle2parquet.domain.errors import InvalidTableNameError, UnsupportedOracleTypeError

INT64_MAX_PRECISION = 18

UNSUPPORTED_ORACLE_TYPES: frozenset[str] = frozenset(
    {
        "CLOB",
        "BLOB",
        "NCLOB",
        "BFILE",
        "LONG",
        "LONG RAW",
        "TIMESTAMP WITH TIME ZONE",
        "TIMESTAMP WITH LOCAL TIME ZONE",
    }
)


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    """Immutable column metadata from Oracle dictionary."""

    name: str
    data_type: str
    precision: int | None = None
    scale: int | None = None


@dataclass(frozen=True, slots=True)
class TableIdentifier:
    """Validated uppercase Oracle table identifier."""

    value: str

    def __post_init__(self) -> None:
        normalized = self.value.strip().upper()
        if not normalized:
            raise InvalidTableNameError("table name must not be empty")
        object.__setattr__(self, "value", normalized)


def map_oracle_column_type(column: ColumnSpec) -> str:
    """Map an Oracle column specification to a deterministic Parquet logical type."""
    normalized_type = column.data_type.strip().upper()
    if normalized_type in UNSUPPORTED_ORACLE_TYPES:
        raise UnsupportedOracleTypeError(
            f"unsupported Oracle type {normalized_type!r} on column {column.name!r}"
        )

    if normalized_type == "NUMBER":
        if column.precision is None:
            raise UnsupportedOracleTypeError(
                f"unbounded NUMBER without precision on column {column.name!r}"
            )
        scale = column.scale or 0
        if scale == 0 and column.precision <= INT64_MAX_PRECISION:
            return "int64"
        return f"decimal128({column.precision}, {scale})"

    if normalized_type in {"DATE", "TIMESTAMP"}:
        return "timestamp[us]"

    if normalized_type in {"VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"}:
        return "string"

    raise UnsupportedOracleTypeError(
        f"unrecognized Oracle type {normalized_type!r} on column {column.name!r}"
    )


class SchemaCatalogPort(Protocol):
    """Outbound port for reading table column metadata."""

    def list_columns(self, table_name: str) -> tuple[ColumnSpec, ...]:
        """Return column specifications for the given table, or empty tuple if missing."""
