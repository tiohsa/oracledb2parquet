"""In-memory test doubles for host resource and Oracle table stats ports."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from oracle2parquet.domain.recommendation import HostResources, TableStats
from oracle2parquet.domain.schema import TableIdentifier


class InMemoryHostResourceProvider:
    """In-memory HostResourceProviderPort returning fixed HostResources."""

    def __init__(self, resources: HostResources) -> None:
        self._resources = resources

    def get_host_resources(self, output_dir: Path) -> HostResources:
        """Return configured HostResources regardless of output_dir."""
        _ = output_dir
        return self._resources


class InMemoryTableStatsProvider:
    """In-memory TableStatsProviderPort backed by a table-id mapping."""

    def __init__(self, stats_by_table: Mapping[TableIdentifier, TableStats] | None = None) -> None:
        self._stats = dict(stats_by_table) if stats_by_table else {}

    def get_table_stats(self, table: TableIdentifier) -> TableStats | None:
        """Return TableStats for *table*, or None if not present."""
        return self._stats.get(table)
