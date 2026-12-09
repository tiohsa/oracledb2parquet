"""Internal implementation of RecommendConfigUseCase."""

from __future__ import annotations

from dataclasses import dataclass

from oracle2parquet.domain.chunking import BoundaryValue
from oracle2parquet.domain.config import DEFAULT_MAX_PART_BYTES, AppConfig, TableConfig
from oracle2parquet.domain.errors import DomainError
from oracle2parquet.domain.ports import HostResourceProviderPort, TableStatsProviderPort
from oracle2parquet.domain.recommendation import (
    GlobalRecommendation,
    HostResources,
    RecommendationReport,
    TableRecommendation,
    TableStats,
    estimate_row_bytes,
    format_byte_size,
    recommend_chunk_width,
    recommend_disk_free_threshold,
    recommend_fetch_size,
    recommend_max_part_rows,
    recommend_parallelism,
)
from oracle2parquet.domain.schema import ColumnSpec, TableIdentifier


@dataclass(frozen=True, slots=True)
class PlannedTableContext:
    """Validated table schema and bounds used as input to recommendation calculation."""

    table: TableConfig
    columns: tuple[ColumnSpec, ...]
    initial_min: BoundaryValue | None
    initial_max: BoundaryValue | None


@dataclass(frozen=True, slots=True)
class RecommendConfigInput:
    """Input DTO for RecommendConfigUseCase."""

    app_config: AppConfig
    planned_tables: tuple[PlannedTableContext, ...]
    existing_run_tables: frozenset[TableIdentifier] = frozenset()


def _is_split_key_nullable(table: TableConfig, columns: tuple[ColumnSpec, ...]) -> bool:
    if table.mode != "chunked" or not table.split_key:
        return False
    main_alias = table.effective_alias
    for col in columns:
        if col.source_alias is not None and col.source_alias != main_alias:
            continue
        source_col = col.source_name or col.name
        if source_col == table.split_key:
            return col.nullable
    return False


def _build_disk_space_warning(
    host: HostResources,
    disk_threshold: int,
    rec_parallelism: int,
    max_part_bytes: int,
) -> str | None:
    rec_required = disk_threshold + rec_parallelism * max_part_bytes
    if host.disk_available_bytes >= rec_required:
        return None
    return (
        f"available disk space ({format_byte_size(host.disk_available_bytes)}) is below "
        f"recommended required space ({format_byte_size(rec_required)}); "
        "applying recommendations may trigger disk guard (exit=3)"
    )


class RecommendConfigUseCase:
    """Compute recommended global and per-table settings from host and Oracle metadata."""

    def __init__(
        self,
        host_provider: HostResourceProviderPort,
        stats_provider: TableStatsProviderPort,
    ) -> None:
        self._host_provider = host_provider
        self._stats_provider = stats_provider

    def _safe_get_stats(self, table: TableIdentifier) -> TableStats | None:
        try:
            return self._stats_provider.get_table_stats(table)
        except DomainError:
            return None

    def _recommend_one_table(
        self,
        ctx: PlannedTableContext,
        host: HostResources,
        rec_parallelism: int,
        request: RecommendConfigInput,
    ) -> TableRecommendation:
        stats = self._safe_get_stats(ctx.table.identifier)
        est_row_bytes, stats_source = estimate_row_bytes(ctx.columns, stats)
        fetch_size = recommend_fetch_size(
            est_row_bytes, rec_parallelism, host.total_memory_bytes
        )
        chunk_width = recommend_chunk_width(
            ctx.table,
            ctx.initial_min,
            ctx.initial_max,
            stats,
            request.app_config.max_chunks,
        )
        skip_reason: str | None = None
        if (
            ctx.table.identifier in request.existing_run_tables
            and ctx.table.mode == "chunked"
        ):
            skip_reason = (
                "existing table run in state.db; run --reset-table before changing chunk_width"
            )
        return TableRecommendation(
            table=ctx.table.identifier,
            fetch_size=fetch_size,
            chunk_width=chunk_width,
            estimated_row_bytes=est_row_bytes,
            stats_source=stats_source,
            split_key_nullable=_is_split_key_nullable(ctx.table, ctx.columns),
            skip_chunk_width_reason=skip_reason,
        )

    def execute(self, request: RecommendConfigInput) -> RecommendationReport:
        """Compute host- and metadata-aware configuration recommendations."""
        host = self._host_provider.get_host_resources(request.app_config.output_dir)
        rec_parallelism, max_rec_parallelism = recommend_parallelism(host.cpu_count)
        table_recs = tuple(
            self._recommend_one_table(ctx, host, rec_parallelism, request)
            for ctx in request.planned_tables
        )
        max_row_bytes = max((rec.estimated_row_bytes for rec in table_recs), default=64)
        max_part_bytes = DEFAULT_MAX_PART_BYTES
        disk_threshold = recommend_disk_free_threshold(host.disk_total_bytes)
        global_rec = GlobalRecommendation(
            parallelism=rec_parallelism,
            max_recommended_parallelism=max_rec_parallelism,
            disk_free_threshold_bytes=disk_threshold,
            max_part_bytes=max_part_bytes,
            max_part_rows=recommend_max_part_rows(max_row_bytes, max_part_bytes),
            disk_space_warning=_build_disk_space_warning(
                host, disk_threshold, rec_parallelism, max_part_bytes
            ),
        )
        return RecommendationReport(global_rec=global_rec, table_recs=table_recs)
