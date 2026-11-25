"""Internal use-case implementation for validating table schemas."""

from dataclasses import dataclass

from oracle2parquet.domain.errors import DomainError
from oracle2parquet.domain.reference_example import (
    SchemaCatalogPort,
    TableIdentifier,
    map_oracle_column_type,
)


@dataclass(frozen=True, slots=True)
class ValidateTableInput:
    """Input DTO for ValidateTableUseCase."""

    table_name: str


@dataclass(frozen=True, slots=True)
class ValidateTableOutput:
    """Output DTO for ValidateTableUseCase."""

    table_name: str
    parquet_schema: dict[str, str]


class ValidateTableUseCase:
    """Validate that an Oracle table's columns map deterministically to Parquet types."""

    def __init__(self, schema_catalog: SchemaCatalogPort) -> None:
        self._schema_catalog = schema_catalog

    def execute(self, request: ValidateTableInput) -> ValidateTableOutput:
        """Validate table existence and map every column to its Parquet type."""
        table_id = TableIdentifier(request.table_name)
        columns = self._schema_catalog.list_columns(table_id.value)
        if not columns:
            raise DomainError(f"table {table_id.value!r} has no columns or does not exist")

        mapped = {
            column.name.strip().upper(): map_oracle_column_type(column)
            for column in columns
        }
        return ValidateTableOutput(table_name=table_id.value, parquet_schema=mapped)
