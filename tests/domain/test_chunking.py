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
from oracle2parquet.domain.config import ColumnSelection, JoinCondition, JoinConfig, TableConfig
from oracle2parquet.domain.errors import ConfigurationError, DomainError, MaxChunksExceededError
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


def _int_table(*, include_null_chunk: bool = False, chunk_width: int = 10) -> TableConfig:
    return TableConfig(
        owner="app",
        table_name="events",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=chunk_width,
        include_null_chunk=include_null_chunk,
    )


def _dt_table(*, chunk_width: timedelta = timedelta(days=1)) -> TableConfig:
    return TableConfig(
        owner="app",
        table_name="events",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=chunk_width,
    )


def test_zero_span_int_and_datetime_produce_single_final_chunk() -> None:
    int_plan = build_chunk_plan(_int_table(), min_val=42, max_val=42, max_chunks=5)
    dt = datetime(2026, 6, 1, 12, 0, 0)
    dt_plan = build_chunk_plan(_dt_table(), min_val=dt, max_val=dt, max_chunks=5)

    assert int_plan.chunks == (ChunkSpec("c000001", "range", 42, 42, True),)
    assert dt_plan.chunks == (ChunkSpec("c000001", "range", dt, dt, True),)


def test_negative_int_range_and_remainder_boundaries() -> None:
    neg_plan = build_chunk_plan(_int_table(), min_val=-25, max_val=-5, max_chunks=5)
    exact_plan = build_chunk_plan(_int_table(), min_val=0, max_val=20, max_chunks=5)
    rem_plan = build_chunk_plan(_int_table(), min_val=0, max_val=21, max_chunks=5)

    assert neg_plan.chunks == (
        ChunkSpec("c000001", "range", -25, -15, False),
        ChunkSpec("c000002", "range", -15, -5, True),
    )
    assert len(exact_plan.chunks) == 2
    assert len(rem_plan.chunks) == 3
    assert rem_plan.chunks[-1] == ChunkSpec("c000003", "range", 20, 21, True)


def test_subsecond_timedelta_and_min_date_boundary() -> None:
    sub_table = _dt_table(chunk_width=timedelta(milliseconds=500))
    t0 = datetime(2026, 1, 1, 0, 0, 0)
    sub_plan = build_chunk_plan(
        sub_table, min_val=t0, max_val=t0 + timedelta(seconds=1.2), max_chunks=5
    )

    min_dt_plan = build_chunk_plan(
        _dt_table(),
        min_val=datetime(1, 1, 1, 0, 0, 0),
        max_val=datetime(1, 1, 2, 0, 0, 0),
        max_chunks=5,
    )

    assert len(sub_plan.range_chunks) == 3
    assert sub_plan.range_chunks[-1].end == t0 + timedelta(seconds=1.2)
    assert len(min_dt_plan.range_chunks) == 1
    assert min_dt_plan.range_chunks[0].start == datetime(1, 1, 1, 0, 0, 0)


def test_max_chunks_exact_limit_vs_plus_one_without_and_with_null() -> None:
    exact = build_chunk_plan(_int_table(), min_val=0, max_val=25, max_chunks=3)
    with_null = build_chunk_plan(
        _int_table(include_null_chunk=True), min_val=0, max_val=15, max_chunks=3
    )

    assert len(exact.chunks) == 3
    assert len(with_null.chunks) == 3
    with pytest.raises(MaxChunksExceededError, match="exceeds max_chunks limit"):
        build_chunk_plan(_int_table(), min_val=0, max_val=25, max_chunks=2)
    with pytest.raises(MaxChunksExceededError, match="exceeds max_chunks limit"):
        build_chunk_plan(_int_table(include_null_chunk=True), min_val=0, max_val=15, max_chunks=2)


def test_max_chunks_one_with_include_null_chunk_on_empty_vs_non_empty() -> None:
    empty_with_null = build_chunk_plan(
        _int_table(include_null_chunk=True), min_val=None, max_val=None, max_chunks=1
    )

    assert empty_with_null.chunks == (ChunkSpec("null", "null", None, None, False),)
    with pytest.raises(MaxChunksExceededError, match="exceeds max_chunks limit"):
        build_chunk_plan(_int_table(include_null_chunk=True), min_val=0, max_val=5, max_chunks=1)


def test_empty_table_without_null_chunk_produces_empty_plan() -> None:
    plan = build_chunk_plan(
        _int_table(include_null_chunk=False), min_val=None, max_val=None, max_chunks=5
    )

    assert plan.chunks == ()
    assert plan.range_chunks == ()
    assert plan.null_chunk is None


@pytest.mark.parametrize("bad_max", [0, -1, True, False])
def test_rejects_invalid_max_chunks(bad_max: int) -> None:
    with pytest.raises(ConfigurationError, match="max_chunks must be a positive integer"):
        build_chunk_plan(_int_table(), min_val=0, max_val=10, max_chunks=bad_max)


@pytest.mark.parametrize(("min_val", "max_val"), [(None, 10), (0, None)])
def test_rejects_one_sided_none_boundaries(min_val: int | None, max_val: int | None) -> None:
    with pytest.raises(ConfigurationError, match="min_val and max_val must both be None or both"):
        build_chunk_plan(_int_table(), min_val=min_val, max_val=max_val, max_chunks=5)


def test_rejects_inverted_min_max_boundaries() -> None:
    with pytest.raises(ConfigurationError, match="max boundary must be greater than or equal"):
        build_chunk_plan(_int_table(), min_val=20, max_val=10, max_chunks=5)


@pytest.mark.parametrize(
    ("plan", "match_pattern"),
    [
        (
            ChunkPlan(TableIdentifier("A", "B"), "h", "full", None, None, ()),
            "full mode plan must contain exactly one 'full' chunk",
        ),
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                None,
                None,
                (
                    ChunkSpec("n1", "null", None, None, False),
                    ChunkSpec("n2", "null", None, None, False),
                ),
            ),
            "at most one 'null' chunk",
        ),
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                None,
                None,
                (ChunkSpec("null", "null", 0, None, False),),
            ),
            "null chunk must not define start or end",
        ),
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                None,
                None,
                (ChunkSpec("c1", "range", 0, 10, True),),
            ),
            "empty table plan must not contain range chunks",
        ),
        (
            ChunkPlan(TableIdentifier("A", "B"), "h", "chunked", 0, 10, ()),
            "non-empty chunked plan must contain at least one range chunk",
        ),
    ],
)
def test_verify_chunk_continuity_rejects_structural_errors(
    plan: ChunkPlan, match_pattern: str
) -> None:
    with pytest.raises(DomainError, match=match_pattern):
        verify_chunk_continuity(plan)


@pytest.mark.parametrize(
    ("plan", "match_pattern"),
    [
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                0,
                10,
                (ChunkSpec("c1", "range", 1, 10, True),),
            ),
            "first range chunk start does not match initial_min",
        ),
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                0,
                10,
                (ChunkSpec("c1", "range", 0, 9, True),),
            ),
            "last range chunk must end at initial_max with is_final=True",
        ),
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                0,
                10,
                (ChunkSpec("c1", "range", 0, 10, False),),
            ),
            "last range chunk must end at initial_max with is_final=True",
        ),
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                0,
                20,
                (
                    ChunkSpec("c1", "range", 0, 10, True),
                    ChunkSpec("c2", "range", 10, 20, True),
                ),
            ),
            "non-final range chunk c1 marked is_final=True",
        ),
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                0,
                20,
                (
                    ChunkSpec("c1", "range", 0, 10, False),
                    ChunkSpec("c2", "range", 10, 10, False),
                    ChunkSpec("c3", "range", 10, 20, True),
                ),
            ),
            "range chunk c2 has invalid boundary ordering",
        ),
        (
            ChunkPlan(
                TableIdentifier("A", "B"),
                "h",
                "chunked",
                0,
                datetime(2026, 1, 1),
                (ChunkSpec("c1", "range", 0, datetime(2026, 1, 1), True),),
            ),
            "mismatched boundary types",
        ),
    ],
)
def test_verify_chunk_continuity_rejects_range_bound_errors(
    plan: ChunkPlan, match_pattern: str
) -> None:
    with pytest.raises(DomainError, match=match_pattern):
        verify_chunk_continuity(plan)


def test_config_hash_preserves_legacy_when_omitted_and_tracks_columns_and_joins() -> None:
    legacy = TableConfig(owner="app", table_name="orders")
    with_alias = TableConfig(owner="app", table_name="orders", alias="o")
    with_cols_a = TableConfig(
        owner="app",
        table_name="orders",
        columns=(ColumnSelection(None, "id", "id"), ColumnSelection(None, "name", "name")),
    )
    with_cols_b = TableConfig(
        owner="app",
        table_name="orders",
        columns=(ColumnSelection(None, "name", "name"), ColumnSelection(None, "id", "id")),
    )
    with_join = TableConfig(
        owner="app",
        table_name="orders",
        alias="o",
        joins=(JoinConfig("inner", "app", "cust", "c", (JoinCondition("o", "cid", "c", "id"),)),),
    )

    assert compute_table_config_hash(legacy) != compute_table_config_hash(with_alias)
    assert compute_table_config_hash(with_cols_a) != compute_table_config_hash(with_cols_b)
    assert compute_table_config_hash(with_alias) != compute_table_config_hash(with_join)
    assert compute_table_config_hash(legacy) != compute_table_config_hash(with_cols_a)
