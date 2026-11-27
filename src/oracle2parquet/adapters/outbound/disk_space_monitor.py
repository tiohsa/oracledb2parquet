"""POSIX disk space monitor adapter enforcing SPEC.md 6.4 safety thresholds."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from oracle2parquet.domain.errors import DiskSpaceExhaustedError
from oracle2parquet.infrastructure.fs import get_free_bytes


def compute_required_free_bytes(
    threshold_bytes: int,
    parallelism: int,
    max_part_bytes: int,
) -> int:
    """Compute required free bytes: threshold + parallelism * max_part_bytes."""
    return threshold_bytes + parallelism * max_part_bytes


class PosixDiskSpaceMonitor:
    """DiskSpaceMonitorPort implementation backed by POSIX statvfs."""

    def __init__(self, free_bytes_provider: Callable[[Path], int] = get_free_bytes) -> None:
        self._free_bytes_provider = free_bytes_provider

    def ensure_free_space(self, path: Path, required_bytes: int) -> int:
        """Return available bytes if >= required_bytes, else raise DiskSpaceExhaustedError."""
        available = self._free_bytes_provider(path)
        if available < required_bytes:
            raise DiskSpaceExhaustedError(
                f"insufficient free disk space at {path}: "
                f"available={available} bytes, required={required_bytes} bytes"
            )
        return available

    def ensure_threshold(
        self,
        path: Path,
        threshold_bytes: int,
        parallelism: int,
        max_part_bytes: int,
    ) -> int:
        """Verify free space meets threshold + parallelism * max_part_bytes."""
        required = compute_required_free_bytes(threshold_bytes, parallelism, max_part_bytes)
        return self.ensure_free_space(path, required)
