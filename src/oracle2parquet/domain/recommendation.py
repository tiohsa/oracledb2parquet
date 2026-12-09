"""Pure domain models and deterministic calculators for config recommendations."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal

from oracle2parquet.domain.chunking import BoundaryValue
from oracle2parquet.domain.config import (
    DEFAULT_DISK_FREE_THRESHOLD_BYTES,
    MAX_PARALLELISM,
    MIN_PARALLELISM,
    TableConfig,
)
from oracle2parquet.domain.schema import ColumnSpec, TableIdentifier

StatsSource = Literal["oracle_stats", "column_metadata_fallback"]

_KIB = 1024
_MIB = _KIB * 1024
_GIB = _MIB * 1024
_TARGET_MEMORY_CEILING_BYTES = 8 * _GIB
_TARGET_MEMORY_FLOOR_BYTES = 256 * _MIB
_FETCH_BUDGET_CAP_BYTES = 16 * _MIB
_FETCH_SIZE_CANDIDATES: tuple[int, ...] = (100, 250, 500, 1_000, 2_000, 5_000, 10_000)
_PART_ROW_CANDIDATES: tuple[int, ...] = (
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
)
_DURATION_CANDIDATES_SEC: tuple[int, ...] = (
    60,
    300,
    900,
    1800,
    3600,
    21600,
    43200,
    86400,
    7 * 86400,
    30 * 86400,
    90 * 86400,
    365 * 86400,
)
_STRING_TYPES: frozenset[str] = frozenset({"VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"})
_MIN_ROW_BYTES = 16
_TARGET_ROWS_PER_CHUNK = 1_000_000
_DEFAULT_FALLBACK_CHUNKS = 100
_SECONDS_PER_DAY = 86400
_SECONDS_PER_HOUR = 3600
_SECONDS_PER_MINUTE = 60


@dataclass(frozen=True, slots=True)
class HostResources:
    """Host hardware and filesystem capacity snapshot."""

    cpu_count: int
    total_memory_bytes: int
    disk_total_bytes: int
    disk_available_bytes: int


@dataclass(frozen=True, slots=True)
class TableStats:
    """Optional Oracle ALL_TABLES statistics for one table."""

    num_rows: int | None = None
    avg_row_len: int | None = None


@dataclass(frozen=True, slots=True)
class GlobalRecommendation:
    """Recommended [global] configuration parameters."""

    parallelism: int
    max_recommended_parallelism: int
    disk_free_threshold_bytes: int
    max_part_bytes: int
    max_part_rows: int
    disk_space_warning: str | None = None


@dataclass(frozen=True, slots=True)
class TableRecommendation:
    """Recommended per-table configuration parameters and diagnostics."""

    table: TableIdentifier
    fetch_size: int
    chunk_width: int | timedelta | None
    estimated_row_bytes: int
    stats_source: StatsSource
    split_key_nullable: bool
    skip_chunk_width_reason: str | None = None


@dataclass(frozen=True, slots=True)
class RecommendationReport:
    """Full recommendation report for global and per-table configuration."""

    global_rec: GlobalRecommendation
    table_recs: tuple[TableRecommendation, ...]


def _estimate_column_bytes(col: ColumnSpec) -> int:
    dtype = col.data_type.upper()
    if dtype in _STRING_TYPES:
        raw_len = col.data_length if col.data_length and col.data_length > 0 else 256
        return max(16, min(raw_len, 4000) // 2)
    if dtype == "NUMBER":
        return 16
    if dtype == "DATE" or dtype.startswith("TIMESTAMP"):
        return 8
    if dtype == "FLOAT":
        return 8
    return 32


def estimate_row_bytes(
    columns: tuple[ColumnSpec, ...], stats: TableStats | None
) -> tuple[int, StatsSource]:
    """Estimate average uncompressed row byte size from Oracle stats or column metadata."""
    if stats is not None and stats.avg_row_len is not None and stats.avg_row_len > 0:
        return stats.avg_row_len, "oracle_stats"
    estimated = sum(_estimate_column_bytes(col) for col in columns)
    return max(_MIN_ROW_BYTES, estimated), "column_metadata_fallback"


def recommend_parallelism(cpu_count: int) -> tuple[int, int]:
    """Return (default_recommended_parallelism, max_recommended_parallelism)."""
    upper = min(MAX_PARALLELISM, max(MIN_PARALLELISM, cpu_count // 2))
    return MIN_PARALLELISM, upper


def recommend_disk_free_threshold(disk_total_bytes: int) -> int:
    """Recommend disk_free_threshold_bytes as min(50GiB, 10% of total disk) rounded cleanly."""
    if disk_total_bytes <= 0:
        return 0
    raw = min(DEFAULT_DISK_FREE_THRESHOLD_BYTES, disk_total_bytes // 10)
    if raw >= _GIB:
        return (raw // _GIB) * _GIB
    if raw >= _MIB:
        return (raw // _MIB) * _MIB
    return raw


def _pick_largest_at_most(candidates: tuple[int, ...], limit: int) -> int:
    chosen = candidates[0]
    for candidate in candidates:
        if candidate <= limit:
            chosen = candidate
    return chosen


def recommend_fetch_size(
    estimated_row_bytes: int, parallelism: int, total_memory_bytes: int
) -> int:
    """Recommend fetch_size keeping Python fetch buffers comfortably within memory limits."""
    target_mem = min(
        _TARGET_MEMORY_CEILING_BYTES,
        max(_TARGET_MEMORY_FLOOR_BYTES, total_memory_bytes // 2),
    )
    budget = min(_FETCH_BUDGET_CAP_BYTES, target_mem // (max(1, parallelism) * 16))
    raw_rows = budget // max(1, estimated_row_bytes)
    return _pick_largest_at_most(_FETCH_SIZE_CANDIDATES, raw_rows)


def recommend_max_part_rows(max_estimated_row_bytes: int, max_part_bytes: int) -> int:
    """Recommend max_part_rows so Parquet parts stay near max_part_bytes."""
    raw_rows = (max_part_bytes * 2) // max(1, max_estimated_row_bytes)
    return _pick_largest_at_most(_PART_ROW_CANDIDATES, raw_rows)


def _target_chunk_count(stats: TableStats | None, max_chunks: int) -> int:
    safe_cap = max(1, max_chunks // 2)
    if stats is not None and stats.num_rows is not None and stats.num_rows > 0:
        needed = (stats.num_rows + _TARGET_ROWS_PER_CHUNK - 1) // _TARGET_ROWS_PER_CHUNK
        return max(1, min(safe_cap, needed))
    return max(1, min(_DEFAULT_FALLBACK_CHUNKS, max_chunks // 10 or 1))


def _round_up_125(value: int) -> int:
    if value <= 1:
        return 1
    power = 1
    while power * 10 <= value:
        power *= 10
    for mult in (1, 2, 5, 10):
        candidate = mult * power
        if candidate >= value:
            return candidate
    return 10 * power


def _recommend_int_chunk_width(
    min_val: int, max_val: int, target_chunks: int, max_chunks: int
) -> int:
    span = max(1, max_val - min_val + 1)
    min_safe = max(1, (span // max_chunks) + 1)
    ideal = max(1, (span + target_chunks - 1) // target_chunks)
    return _round_up_125(max(ideal, min_safe))


def _recommend_datetime_chunk_width(
    min_val: datetime, max_val: datetime, target_chunks: int, max_chunks: int
) -> timedelta:
    span_sec = max(1, int((max_val - min_val).total_seconds()) + 1)
    min_safe_sec = max(1, (span_sec // max_chunks) + 1)
    ideal_sec = max(1, (span_sec + target_chunks - 1) // target_chunks)
    needed_sec = max(ideal_sec, min_safe_sec)
    for sec in _DURATION_CANDIDATES_SEC:
        if sec >= needed_sec:
            return timedelta(seconds=sec)
    days = (needed_sec + _SECONDS_PER_DAY - 1) // _SECONDS_PER_DAY
    return timedelta(days=max(1, days))


def recommend_chunk_width(
    table: TableConfig,
    min_val: BoundaryValue | None,
    max_val: BoundaryValue | None,
    stats: TableStats | None,
    max_chunks: int,
) -> int | timedelta | None:
    """Recommend clean chunk_width within max_chunks for chunked tables."""
    if table.mode != "chunked" or min_val is None or max_val is None:
        return None
    target_chunks = _target_chunk_count(stats, max_chunks)
    if isinstance(min_val, datetime) and isinstance(max_val, datetime):
        return _recommend_datetime_chunk_width(min_val, max_val, target_chunks, max_chunks)
    if (
        isinstance(min_val, int)
        and isinstance(max_val, int)
        and not isinstance(min_val, bool)
        and not isinstance(max_val, bool)
    ):
        return _recommend_int_chunk_width(min_val, max_val, target_chunks, max_chunks)
    return None


def format_byte_size(num_bytes: int) -> str:
    """Format byte size as a human-readable string accepted by TomlConfigLoader."""
    if num_bytes <= 0:
        return "0B"
    for suffix, unit in (("GiB", _GIB), ("MiB", _MIB), ("KiB", _KIB)):
        if num_bytes % unit == 0:
            return f"{num_bytes // unit}{suffix}"
    return f"{num_bytes}B"


def format_count_size(count: int) -> str | int:
    """Format integer count as K/M/G string when exact, else plain int."""
    for suffix, unit in (("G", 1_000_000_000), ("M", 1_000_000), ("K", 1_000)):
        if count >= unit and count % unit == 0:
            return f"{count // unit}{suffix}"
    return count


def format_duration(delta: timedelta) -> str:
    """Format positive timedelta as d/h/m/s duration string accepted by TomlConfigLoader."""
    total_sec = max(1, int(delta.total_seconds()))
    for suffix, unit in (
        ("d", _SECONDS_PER_DAY),
        ("h", _SECONDS_PER_HOUR),
        ("m", _SECONDS_PER_MINUTE),
    ):
        if total_sec % unit == 0:
            return f"{total_sec // unit}{suffix}"
    return f"{total_sec}s"
