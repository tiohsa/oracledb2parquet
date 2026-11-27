"""Internal implementation of PlanTableUseCase."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from oracle2parquet.domain.chunking import ChunkPlan, build_chunk_plan
from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.errors import ConfigurationError, DomainError
from oracle2parquet.domain.ports import MinMaxProviderPort, SchemaCatalogPort
from oracle2parquet.domain.schema import (
    ArrowColumnType,
    ColumnSpec,
    TableIdentifier,
    map_oracle_column_type,
)


@dataclass(frozen=True, slots=True)
class PlanTableInput:
    """Input DTO for PlanTableUseCase."""

    table: TableConfig
    max_chunks: int


@dataclass(frozen=True, slots=True)
class PlanTableOutput:
    """Output DTO for PlanTableUseCase."""

    table: TableIdentifier
    columns: tuple[ColumnSpec, ...]
    arrow_schema: tuple[tuple[str, ArrowColumnType], ...]
    chunk_plan: ChunkPlan


def _is_compatible_split_key_type(
    mapped_type: ArrowColumnType,
    split_key_type: Literal["int", "datetime"] | None,
) -> bool:
    if split_key_type == "int":
        return mapped_type.kind == "int64" or (
            mapped_type.kind == "decimal128" and mapped_type.scale == 0
        )
    if split_key_type == "datetime":
        return mapped_type.kind == "timestamp_us"
    return False


def _validate_split_key_column(
    table: TableConfig,
    schema_map: dict[str, ArrowColumnType],
) -> str:
    split_key = table.split_key
    if split_key is None or split_key not in schema_map:
        raise ConfigurationError(
            f"split_key {split_key!r} not found in table {table.full_name!r}"
        )
    mapped_type = schema_map[split_key]
    if not _is_compatible_split_key_type(mapped_type, table.split_key_type):
        raise ConfigurationError(
            f"split_key {split_key!r} in {table.full_name!r} has incompatible type "
            f"{mapped_type.logical_name!r} for split_key_type={table.split_key_type!r}"
        )
    return split_key


class PlanTableUseCase:
    """Validate table schema against SPEC allowlist and build a verified ChunkPlan."""

    def __init__(
        self,
        schema_catalog: SchemaCatalogPort,
        min_max_provider: MinMaxProviderPort,
    ) -> None:
        self._schema_catalog = schema_catalog
        self._min_max_provider = min_max_provider

    def _resolve_min_max(
        self,
        table: TableConfig,
        schema_map: dict[str, ArrowColumnType],
    ) -> tuple[int | datetime | None, int | datetime | None]:
        if table.mode != "chunked":
            return None, None
        split_key = _validate_split_key_column(table, schema_map)
        return self._min_max_provider.get_min_max(
            table.identifier,
            split_key,
            range_start=table.range_start,
            range_end=table.range_end,
        )

    def execute(self, request: PlanTableInput) -> PlanTableOutput:
        """Validate columns, verify split key, and compute a deterministic ChunkPlan."""
        table_id = request.table.identifier
        columns = self._schema_catalog.list_columns(table_id)
        if not columns:
            raise DomainError(
                f"table {table_id.qualified_name!r} has no columns or does not exist"
            )

        arrow_schema = tuple((col.name, map_oracle_column_type(col)) for col in columns)
        min_val, max_val = self._resolve_min_max(request.table, dict(arrow_schema))

        chunk_plan = build_chunk_plan(
            table=request.table,
            min_val=min_val,
            max_val=max_val,
            max_chunks=request.max_chunks,
        )
        return PlanTableOutput(
            table=table_id,
            columns=columns,
            arrow_schema=arrow_schema,
            chunk_plan=chunk_plan,
        )
