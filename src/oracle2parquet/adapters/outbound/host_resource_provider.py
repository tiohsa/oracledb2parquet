"""POSIX host resource provider adapter for CPU, memory, and disk capacity."""

from __future__ import annotations

from pathlib import Path

from oracle2parquet.domain.recommendation import HostResources
from oracle2parquet.infrastructure.fs import get_filesystem_space
from oracle2parquet.infrastructure.runtime import get_cpu_count, get_total_memory_bytes


class PosixHostResourceProvider:
    """HostResourceProviderPort backed by OS CPU, sysconf memory, and statvfs calls."""

    def get_host_resources(self, output_dir: Path) -> HostResources:
        """Inspect host CPU count, RAM size, and output_dir filesystem capacity."""
        total_bytes, available_bytes = get_filesystem_space(output_dir)
        return HostResources(
            cpu_count=get_cpu_count(),
            total_memory_bytes=get_total_memory_bytes(),
            disk_total_bytes=total_bytes,
            disk_available_bytes=available_bytes,
        )
