"""Unit tests for chunk planning, boundary continuity, and deterministic config hashing."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from oracle2parquet.domain.chunking import (
    ChunkPlan,
    ChunkSpec,
    build_chunk_plan,
    compute_table_config_hash,
    verify_chunk_continuity,
)
from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.errors import DomainError, MaxChunksExceededError
from oracle2parquet.domain.schema import TableIdentifier

INT64_MAX = (1 << 63) - 1


def test_builds_full_mode_plan_with_single_full_chunk() -> None:
    table = TableConfig(owner="app", table_name="codes", mode="full")

    plan = build_chunk_plan(table, min_val=None, max_val=None, max_chunks=10)

    assert plan.mode == "full"
    assert plan.chunks == (ChunkSpec("full", "full", None, None, True),)


def test_builds_contiguous_int_chunks_with_final_closed_bound() -> None:
    table = TableConfig(
        owner="app",
        table_name="events",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=10,
    )

    plan = build_chunk_plan(table, min_val=0, max_val=25, max_chunks=10)

    assert plan.chunks == (
        ChunkSpec("c000001", "range", 0, 10, False),
        ChunkSpec("c000002", "range", 10, 20, False),
        ChunkSpec("c000003", "range", 20, 25, True),
    )


def test_handles_int64_max_without_overflow() -> None:
    table = TableConfig(
        owner="app",
        table_name="events",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=100,
    )

    plan = build_chunk_plan(table, min_val=INT64_MAX - 50, max_val=INT64_MAX, max_chunks=10)

    assert plan.chunks == (
        ChunkSpec("c000001", "range", INT64_MAX - 50, INT64_MAX, True),
    )


def test_builds_datetime_chunks_up_to_9999_12_31_and_null_chunk() -> None:
    table = TableConfig(
        owner="app",
        table_name="tx",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(days=1),
        include_null_chunk=True,
    )
    start = datetime(9999, 12, 30, 0, 0, 0)
    end = datetime(9999, 12, 31, 23, 59, 59, 999999)

    plan = build_chunk_plan(table, min_val=start, max_val=end, max_chunks=10)

    assert len(plan.range_chunks) == 2
    assert plan.range_chunks[-1].end == end
    assert plan.range_chunks[-1].is_final is True
    assert plan.null_chunk == ChunkSpec("null", "null", None, None, False)


def test_empty_or_all_null_table_produces_zero_range_chunks() -> None:
    table = TableConfig(
        owner="app",
        table_name="empty_tx",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(days=1),
        include_null_chunk=True,
    )

    plan = build_chunk_plan(table, min_val=None, max_val=None, max_chunks=10)

    assert plan.range_chunks == ()
    assert plan.null_chunk == ChunkSpec("null", "null", None, None, False)


def test_exceeding_max_chunks_fails_immediately_for_extreme_dates() -> None:
    table = TableConfig(
        owner="app",
        table_name="skewed",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(seconds=1),
    )

    with pytest.raises(MaxChunksExceededError, match="exceeds max_chunks limit"):
        build_chunk_plan(
            table,
            min_val=datetime(1900, 1, 1),
            max_val=datetime(9999, 12, 31),
            max_chunks=10_000,
        )


def test_verify_chunk_continuity_rejects_boundary_gap() -> None:
    broken = ChunkPlan(
        table=TableIdentifier("APP", "EVENTS"),
        config_hash="abc",
        mode="chunked",
        initial_min=0,
        initial_max=30,
        chunks=(
            ChunkSpec("c000001", "range", 0, 10, False),
            ChunkSpec("c000002", "range", 11, 30, True),
        ),
    )

    with pytest.raises(DomainError, match="chunk boundary discontinuity"):
        verify_chunk_continuity(broken)


def test_config_hash_is_deterministic_and_sensitive_to_chunk_settings() -> None:
    base = TableConfig(
        "app", "orders", mode="chunked", split_key="id", split_key_type="int", chunk_width=100
    )
    same = TableConfig(
        "APP", "ORDERS", mode="chunked", split_key="ID", split_key_type="int", chunk_width=100
    )
    changed_width = TableConfig(
        "app", "orders", mode="chunked", split_key="id", split_key_type="int", chunk_width=200
    )
    changed_null = TableConfig(
        "app",
        "orders",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=100,
        include_null_chunk=True,
    )

    assert compute_table_config_hash(base) == compute_table_config_hash(same)
    assert compute_table_config_hash(base) != compute_table_config_hash(changed_width)
    assert compute_table_config_hash(base) != compute_table_config_hash(changed_null)


def test_config_hash_is_sensitive_to_int_range_bounds() -> None:
    base = TableConfig(
        "app", "orders", mode="chunked", split_key="id", split_key_type="int", chunk_width=100
    )
    with_start = TableConfig(
        "app",
        "orders",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=100,
        range_start=10,
    )
    with_end = TableConfig(
        "app",
        "orders",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=100,
        range_end=500,
    )
    with_both = TableConfig(
        "app",
        "orders",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=100,
        range_start=10,
        range_end=500,
    )

    assert compute_table_config_hash(base) != compute_table_config_hash(with_start)
    assert compute_table_config_hash(base) != compute_table_config_hash(with_end)
    assert compute_table_config_hash(with_start) != compute_table_config_hash(with_both)


def test_config_hash_is_sensitive_to_datetime_range_bounds() -> None:
    base = TableConfig(
        "app",
        "orders",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(days=1),
    )
    with_range = TableConfig(
        "app",
        "orders",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(days=1),
        range_start=datetime(2026, 1, 1),
        range_end=datetime(2026, 1, 31),
    )
    shifted_end = TableConfig(
        "app",
        "orders",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(days=1),
        range_start=datetime(2026, 1, 1),
        range_end=datetime(2026, 2, 1),
    )

    assert compute_table_config_hash(base) != compute_table_config_hash(with_range)
    assert compute_table_config_hash(with_range) != compute_table_config_hash(shifted_end)
