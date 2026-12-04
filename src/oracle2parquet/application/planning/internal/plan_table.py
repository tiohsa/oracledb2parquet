"""Internal implementation of PlanTableUseCase."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from oracle2parquet.domain.chunking import ChunkPlan, build_chunk_plan
from oracle2parquet.domain.config import JoinConfig, TableConfig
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
    main_col_map: dict[str, ColumnSpec],
) -> str:
    split_key = table.split_key
    if split_key is None or split_key not in main_col_map:
        raise ConfigurationError(
            f"split_key {split_key!r} not found in table {table.full_name!r}"
        )
    mapped_type = map_oracle_column_type(main_col_map[split_key])
    if not _is_compatible_split_key_type(mapped_type, table.split_key_type):
        raise ConfigurationError(
            f"split_key {split_key!r} in {table.full_name!r} has incompatible type "
            f"{mapped_type.logical_name!r} for split_key_type={table.split_key_type!r}"
        )
    return split_key


def _load_alias_columns(
    schema_catalog: SchemaCatalogPort,
    table: TableConfig,
) -> tuple[tuple[ColumnSpec, ...], dict[str, dict[str, ColumnSpec]]]:
    main_columns = schema_catalog.list_columns(table.identifier)
    if not main_columns:
        raise DomainError(
            f"table {table.identifier.qualified_name!r} has no columns or does not exist"
        )
    alias_map: dict[str, dict[str, ColumnSpec]] = {
        table.effective_alias: {col.name: col for col in main_columns}
    }
    for join in table.joins:
        join_cols = schema_catalog.list_columns(join.identifier)
        if not join_cols:
            raise DomainError(
                f"table {join.identifier.qualified_name!r} has no columns or does not exist"
            )
        alias_map[join.alias] = {col.name: col for col in join_cols}
    return main_columns, alias_map


def _validate_join_keys(
    table: TableConfig,
    alias_map: dict[str, dict[str, ColumnSpec]],
) -> None:
    for join in table.joins:
        for cond in join.on:
            left_col = alias_map[cond.left_alias].get(cond.left_column)
            if left_col is None:
                raise ConfigurationError(
                    f"join {join.alias!r}: column {cond.left_alias}.{cond.left_column} not found"
                )
            right_col = alias_map[cond.right_alias].get(cond.right_column)
            if right_col is None:
                raise ConfigurationError(
                    f"join {join.alias!r}: column {cond.right_alias}.{cond.right_column} not found"
                )
            map_oracle_column_type(left_col)
            map_oracle_column_type(right_col)


def _collect_left_nullable_aliases(joins: tuple[JoinConfig, ...]) -> set[str]:
    left_nullable: set[str] = set()
    for join in joins:
        if join.join_type == "left" or any(
            cond.left_alias in left_nullable for cond in join.on
        ):
            left_nullable.add(join.alias)
    return left_nullable


def _project_default_columns(
    table: TableConfig,
    main_columns: tuple[ColumnSpec, ...],
) -> tuple[ColumnSpec, ...]:
    if not table.joins:
        return main_columns
    return tuple(
        ColumnSpec(
            name=col.name,
            data_type=col.data_type,
            precision=col.precision,
            scale=col.scale,
            nullable=col.nullable,
            source_alias=table.effective_alias,
            source_name=col.name,
        )
        for col in main_columns
    )


def _project_selected_columns(
    table: TableConfig,
    alias_map: dict[str, dict[str, ColumnSpec]],
) -> tuple[ColumnSpec, ...]:
    has_joins = bool(table.joins)
    left_nullable = _collect_left_nullable_aliases(table.joins)
    projected: list[ColumnSpec] = []
    for sel in table.columns:
        target_alias = sel.source_alias or table.effective_alias
        raw = alias_map[target_alias].get(sel.source_column)
        if raw is None:
            raise ConfigurationError(
                f"column {target_alias}.{sel.source_column} not found in table {table.full_name!r}"
            )
        projected.append(
            ColumnSpec(
                name=sel.output_name,
                data_type=raw.data_type,
                precision=raw.precision,
                scale=raw.scale,
                nullable=(raw.nullable or target_alias in left_nullable),
                source_alias=target_alias if has_joins else None,
                source_name=raw.name,
            )
        )
    return tuple(projected)


def _resolve_projected_columns(
    table: TableConfig,
    main_columns: tuple[ColumnSpec, ...],
    alias_map: dict[str, dict[str, ColumnSpec]],
) -> tuple[ColumnSpec, ...]:
    if not table.columns:
        return _project_default_columns(table, main_columns)
    return _project_selected_columns(table, alias_map)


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
        main_col_map: dict[str, ColumnSpec],
    ) -> tuple[int | datetime | None, int | datetime | None]:
        if table.mode != "chunked":
            return None, None
        split_key = _validate_split_key_column(table, main_col_map)
        return self._min_max_provider.get_min_max(
            table.identifier,
            split_key,
            range_start=table.range_start,
            range_end=table.range_end,
        )

    def execute(self, request: PlanTableInput) -> PlanTableOutput:
        """Validate columns, verify split key, and compute a deterministic ChunkPlan."""
        table_id = request.table.identifier
        main_columns, alias_map = _load_alias_columns(self._schema_catalog, request.table)
        _validate_join_keys(request.table, alias_map)
        projected_columns = _resolve_projected_columns(request.table, main_columns, alias_map)

        arrow_schema = tuple((col.name, map_oracle_column_type(col)) for col in projected_columns)
        min_val, max_val = self._resolve_min_max(
            request.table, alias_map[request.table.effective_alias]
        )

        chunk_plan = build_chunk_plan(
            table=request.table,
            min_val=min_val,
            max_val=max_val,
            max_chunks=request.max_chunks,
        )
        return PlanTableOutput(
            table=table_id,
            columns=projected_columns,
            arrow_schema=arrow_schema,
            chunk_plan=chunk_plan,
        )
