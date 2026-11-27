"""Behavior tests for FsChunkCleaner per-chunk artifact cleanup."""

from __future__ import annotations

from pathlib import Path

from oracle2parquet.adapters.outbound.in_memory_extraction import FsChunkCleaner
from oracle2parquet.domain.schema import TableIdentifier


def test_cleanup_chunk_removes_staging_and_unpromoted_parts_only(tmp_path: Path) -> None:
    table = TableIdentifier("APP", "ORDERS")
    table_dir = tmp_path / table.qualified_name
    target_staging = table_dir / ".staging" / "c000001"
    other_staging = table_dir / ".staging" / "c000002"
    target_staging.mkdir(parents=True)
    other_staging.mkdir(parents=True)

    (target_staging / "APP_ORDERS_c000001_part000001.parquet.tmp").write_bytes(b"tmp")
    target_part = table_dir / "APP_ORDERS_c000001_part000001.parquet"
    target_tmp = table_dir / "APP_ORDERS_c000001_part000002.parquet.tmp"
    other_part = table_dir / "APP_ORDERS_c000002_part000001.parquet"
    other_staged = other_staging / "APP_ORDERS_c000002_part000001.parquet.tmp"
    for path in (target_part, target_tmp, other_part, other_staged):
        path.write_bytes(b"data")

    FsChunkCleaner().cleanup_chunk(table, "c000001", tmp_path)

    assert not target_staging.exists()
    assert not target_part.exists()
    assert not target_tmp.exists()
    assert other_part.exists()
    assert other_staged.exists()


def test_cleanup_chunk_is_safe_when_table_dir_does_not_exist(tmp_path: Path) -> None:
    table = TableIdentifier("APP", "MISSING")
    FsChunkCleaner().cleanup_chunk(table, "c000001", tmp_path)
    assert not (tmp_path / table.qualified_name).exists()
