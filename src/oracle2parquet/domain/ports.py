"""Outbound port Protocol definitions for Clean Architecture boundaries."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from oracle2parquet.domain.chunking import BoundaryValue, ChunkPlan, ChunkSpec, ChunkStatus
from oracle2parquet.domain.config import AppConfig, OracleCredentials
from oracle2parquet.domain.recommendation import (
    HostResources,
    RecommendationReport,
    TableStats,
)
from oracle2parquet.domain.schema import ArrowColumnType, ColumnSpec, TableIdentifier


@dataclass(frozen=True, slots=True)
class ChunkFileRecord:
    """Metadata for a single finalized Parquet part file."""

    file_name: str
    byte_size: int
    row_count: int


@dataclass(frozen=True, slots=True)
class ChunkStateRecord:
    """Persisted state of a single chunk in the state repository."""

    chunk: ChunkSpec
    status: ChunkStatus
    row_count: int
    error_message: str | None = None
    files: tuple[ChunkFileRecord, ...] = ()


@dataclass(frozen=True, slots=True)
class TableRunRecord:
    """Persisted table-level run metadata and initial MIN/MAX bounds."""

    table: TableIdentifier
    config_hash: str
    status: str
    initial_min: BoundaryValue | None
    initial_max: BoundaryValue | None
    started_at: str
    finished_at: str | None = None


@dataclass(frozen=True, slots=True)
class ChunkWriteRequest:
    """Parameters for writing a single chunk to staged Parquet part files."""

    table: TableIdentifier
    chunk: ChunkSpec
    schema: tuple[tuple[str, ArrowColumnType], ...]
    output_dir: Path
    max_part_rows: int
    max_part_bytes: int


@dataclass(frozen=True, slots=True)
class ChunkWriteResult:
    """Finalized output summary for one written chunk."""

    row_count: int
    files: tuple[ChunkFileRecord, ...]


class SchemaCatalogPort(Protocol):
    """Outbound port for reading Oracle ALL_TAB_COLUMNS metadata."""

    def list_columns(self, table: TableIdentifier) -> tuple[ColumnSpec, ...]:
        """Return ordered column specs for the given table, or empty tuple if missing."""


class MinMaxProviderPort(Protocol):
    """Outbound port for querying MIN/MAX bounds of a split key column."""

    def get_min_max(
        self,
        table: TableIdentifier,
        split_key: str,
        *,
        range_start: BoundaryValue | None = None,
        range_end: BoundaryValue | None = None,
    ) -> tuple[BoundaryValue | None, BoundaryValue | None]:
        """Return (min_val, max_val) for split_key, or (None, None) when empty/all-NULL."""


class ConfigLoaderPort(Protocol):
    """Outbound port for loading TOML application config and env credentials."""

    def load_app_config(self, config_path: Path) -> AppConfig:
        """Load and validate AppConfig from a TOML file."""

    def load_credentials(self) -> OracleCredentials:
        """Load OracleCredentials from environment variables."""


class StateRepositoryPort(Protocol):
    """Outbound port for durable table/chunk progress state management."""

    def get_table_run(self, table: TableIdentifier) -> TableRunRecord | None:
        """Return persisted table run metadata, or None if not yet initialized."""

    def save_plan(self, plan: ChunkPlan) -> None:
        """Persist a new ChunkPlan or validate config_hash against an existing run."""

    def list_chunks(self, table: TableIdentifier) -> tuple[ChunkStateRecord, ...]:
        """Return all persisted chunks and their current states for a table."""

    def mark_chunk_running(self, table: TableIdentifier, chunk_id: str) -> None:
        """Transition a chunk to running status."""

    def mark_chunk_completed(
        self, table: TableIdentifier, chunk_id: str, result: ChunkWriteResult
    ) -> None:
        """Persist finalized file metadata and mark a chunk completed."""

    def mark_chunk_failed(
        self, table: TableIdentifier, chunk_id: str, error_message: str
    ) -> None:
        """Record an error message and mark a chunk failed."""

    def mark_chunk_pending(self, table: TableIdentifier, chunk_id: str) -> None:
        """Reset an interrupted chunk back to pending status."""

    def mark_table_completed(self, table: TableIdentifier) -> None:
        """Mark the table run completed with a finish timestamp."""

    def recover_incomplete_chunks(
        self, table: TableIdentifier, output_dir: Path
    ) -> tuple[str, ...]:
        """Remove staging/unpromoted files for non-completed chunks and reset to pending."""

    def reset_table(self, table: TableIdentifier, output_dir: Path) -> None:
        """Delete persisted state, output files, staging, and table manifest for one table."""


class ParquetWriterPort(Protocol):
    """Outbound port for writing Arrow/Parquet chunks with atomic promotion."""

    def write_chunk(
        self,
        request: ChunkWriteRequest,
        batches: Iterator[Sequence[Sequence[object]]],
    ) -> ChunkWriteResult:
        """Write batches to staged Parquet files, verify footer rows, and promote atomically."""

    def release_memory(self) -> None:
        """Release unused Arrow memory pool allocations between chunks."""


class DiskSpaceMonitorPort(Protocol):
    """Outbound port for checking available free disk space on the output filesystem."""

    def ensure_free_space(self, path: Path, required_bytes: int) -> int:
        """Return available bytes if >= required_bytes, else raise DiskSpaceExhaustedError."""


class ChunkReaderPort(Protocol):
    """Outbound port for streaming row batches for a chunk from Oracle."""

    def read_chunk(
        self,
        table: TableIdentifier,
        columns: tuple[ColumnSpec, ...],
        chunk: ChunkSpec,
        fetch_size: int,
    ) -> Iterator[Sequence[Sequence[object]]]:
        """Yield row batches for the given table chunk."""

    def count_rows(
        self,
        table: TableIdentifier,
        *,
        split_key: str | None = None,
        range_start: BoundaryValue | None = None,
        range_end: BoundaryValue | None = None,
        include_null_chunk: bool = False,
    ) -> int:
        """Return exact SELECT COUNT(*) for the table or configured extraction range."""


class BackoffPort(Protocol):
    """Outbound port for retry backoff sleeping."""

    def sleep(self, seconds: float) -> None:
        """Sleep for the requested number of seconds."""


class HostResourceProviderPort(Protocol):
    """Outbound port for inspecting host CPU, memory, and filesystem capacity."""

    def get_host_resources(self, output_dir: Path) -> HostResources:
        """Return HostResources for the local machine and output_dir filesystem."""


class TableStatsProviderPort(Protocol):
    """Outbound port for reading optional Oracle ALL_TABLES statistics."""

    def get_table_stats(self, table: TableIdentifier) -> TableStats | None:
        """Return TableStats if available, or None when unavailable/uncollected."""


class ConfigWriterPort(Protocol):
    """Outbound port for persisting recommended values into the TOML config file."""

    def apply_recommendations(
        self, config_path: Path, report: RecommendationReport
    ) -> Path:
        """Back up config_path and write recommended settings atomically; return backup path."""
