"""Behavior tests for pure domain recommendation calculators and formatters."""

from __future__ import annotations

from datetime import datetime, timedelta

from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.recommendation import (
    TableStats,
    estimate_row_bytes,
    format_byte_size,
    format_count_size,
    format_duration,
    recommend_chunk_width,
    recommend_disk_free_threshold,
    recommend_fetch_size,
    recommend_max_part_rows,
    recommend_parallelism,
)
from oracle2parquet.domain.schema import ColumnSpec


def test_estimate_row_bytes_prefers_positive_oracle_avg_row_len() -> None:
    cols = (ColumnSpec("ID", "NUMBER", 18, 0), ColumnSpec("BODY", "VARCHAR2", data_length=4000))
    est, src = estimate_row_bytes(cols, TableStats(num_rows=100, avg_row_len=320))

    assert est == 320
    assert src == "oracle_stats"


def test_estimate_row_bytes_falls_back_to_column_metadata() -> None:
    cols = (
        ColumnSpec("ID", "NUMBER", 18, 0),
        ColumnSpec("CREATED_AT", "DATE"),
        ColumnSpec("SCORE", "FLOAT", 63),
        ColumnSpec("BODY", "VARCHAR2", data_length=4000),
        ColumnSpec("FLAG", "OTHER_CUSTOM"),
    )
    est, src = estimate_row_bytes(cols, TableStats(num_rows=None, avg_row_len=None))

    assert src == "column_metadata_fallback"
    assert est == 16 + 8 + 8 + 2000 + 32


def test_recommend_parallelism_and_disk_free_threshold() -> None:
    assert recommend_parallelism(1) == (1, 1)
    assert recommend_parallelism(4) == (1, 2)
    assert recommend_parallelism(16) == (1, 4)
    assert recommend_disk_free_threshold(200 * 1024**3) == 20 * 1024**3
    assert recommend_disk_free_threshold(1024 * 1024**3) == 50 * 1024**3


def test_recommend_disk_free_threshold_handles_small_and_zero_disks() -> None:
    assert recommend_disk_free_threshold(0) == 0
    assert recommend_disk_free_threshold(50 * 1024**2) == 5 * 1024**2
    assert recommend_disk_free_threshold(500) == 50


def test_recommend_fetch_size_and_max_part_rows_scale_down_for_wide_rows() -> None:
    narrow_fetch = recommend_fetch_size(128, 1, 16 * 1024**3)
    wide_fetch = recommend_fetch_size(8192, 1, 16 * 1024**3)
    wide_part_rows = recommend_max_part_rows(8192, 200 * 1024**2)

    assert narrow_fetch == 10_000
    assert wide_fetch == 2_000
    assert wide_part_rows == 50_000


def test_recommend_chunk_width_int_and_datetime_stay_within_max_chunks() -> None:
    int_tbl = TableConfig(
        owner="APP", table_name="ORDERS", mode="chunked",
        split_key="ID", split_key_type="int", chunk_width=1,
    )
    dt_tbl = TableConfig(
        owner="APP", table_name="EVENTS", mode="chunked",
        split_key="TS", split_key_type="datetime", chunk_width=timedelta(hours=1),
    )
    int_width = recommend_chunk_width(
        int_tbl, 1, 10_000_000, TableStats(num_rows=5_000_000), max_chunks=100
    )
    dt_width = recommend_chunk_width(
        dt_tbl,
        datetime(2025, 1, 1),
        datetime(2026, 1, 1),
        TableStats(num_rows=None),
        max_chunks=100,
    )

    assert isinstance(int_width, int)
    assert (10_000_000 // int_width) < 100
    assert isinstance(dt_width, timedelta)
    assert dt_width >= timedelta(days=7)


def test_recommend_chunk_width_returns_none_for_full_or_missing_bounds() -> None:
    full_tbl = TableConfig(owner="APP", table_name="ITEMS", mode="full")
    chunked_tbl = TableConfig(
        owner="APP", table_name="ORDERS", mode="chunked",
        split_key="ID", split_key_type="int", chunk_width=10,
    )
    assert recommend_chunk_width(full_tbl, 1, 100, None, max_chunks=100) is None
    assert recommend_chunk_width(chunked_tbl, None, None, None, max_chunks=100) is None


def test_formatters_produce_round_trippable_strings() -> None:
    assert format_byte_size(50 * 1024**3) == "50GiB"
    assert format_byte_size(200 * 1024**2) == "200MiB"
    assert format_count_size(1_000_000) == "1M"
    assert format_count_size(12_345) == 12_345
    assert format_duration(timedelta(days=7)) == "7d"
