"""Behavior tests for PosixDiskSpaceMonitor and threshold calculations."""

from __future__ import annotations

from pathlib import Path

import pytest

from oracle2parquet.adapters.outbound.disk_space_monitor import (
    PosixDiskSpaceMonitor,
    compute_required_free_bytes,
)
from oracle2parquet.domain.errors import DiskSpaceExhaustedError


def test_succeeds_when_available_equals_exact_required_threshold(tmp_path: Path) -> None:
    required = compute_required_free_bytes(
        threshold_bytes=50_000, parallelism=2, max_part_bytes=10_000
    )
    monitor = PosixDiskSpaceMonitor(free_bytes_provider=lambda _p: required)

    available = monitor.ensure_threshold(
        path=tmp_path,
        threshold_bytes=50_000,
        parallelism=2,
        max_part_bytes=10_000,
    )

    assert required == 70_000
    assert available == 70_000


def test_raises_when_available_is_one_byte_below_threshold(tmp_path: Path) -> None:
    required = compute_required_free_bytes(
        threshold_bytes=50_000, parallelism=2, max_part_bytes=10_000
    )
    monitor = PosixDiskSpaceMonitor(free_bytes_provider=lambda _p: required - 1)

    with pytest.raises(
        DiskSpaceExhaustedError,
        match=r"available=69999 bytes, required=70000 bytes",
    ):
        monitor.ensure_threshold(
            path=tmp_path,
            threshold_bytes=50_000,
            parallelism=2,
            max_part_bytes=10_000,
        )


def test_real_statvfs_walks_up_for_nonexistent_output_subdir(tmp_path: Path) -> None:
    monitor = PosixDiskSpaceMonitor()
    nonexistent = tmp_path / "deep" / "nested" / "output"

    available = monitor.ensure_free_space(nonexistent, required_bytes=1)

    assert available >= 1
