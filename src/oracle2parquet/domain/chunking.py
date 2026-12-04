"""Chunk planning, boundary continuity verification, and deterministic config hashing."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, TypeGuard

from oracle2parquet.domain.config import ColumnSelection, ExtractionMode, JoinConfig, TableConfig
from oracle2parquet.domain.errors import ConfigurationError, DomainError, MaxChunksExceededError
from oracle2parquet.domain.schema import TableIdentifier

BoundaryValue = int | datetime
ChunkKind = Literal["full", "range", "null"]
ChunkStatus = Literal["pending", "running", "completed", "failed"]

_ONE_MICROSECOND = timedelta(microseconds=1)


@dataclass(frozen=True, slots=True)
class ChunkSpec:
    """Immutable definition of a single extraction chunk."""

    chunk_id: str
    kind: ChunkKind
    start: BoundaryValue | None
    end: BoundaryValue | None
    is_final: bool


@dataclass(frozen=True, slots=True)
class ChunkPlan:
    """Deterministic extraction plan for one table."""

    table: TableIdentifier
    config_hash: str
    mode: ExtractionMode
    initial_min: BoundaryValue | None
    initial_max: BoundaryValue | None
    chunks: tuple[ChunkSpec, ...]

    @property
    def range_chunks(self) -> tuple[ChunkSpec, ...]:
        """Return only range chunks in order."""
        return tuple(c for c in self.chunks if c.kind == "range")

    @property
    def null_chunk(self) -> ChunkSpec | None:
        """Return the dedicated IS NULL chunk if present."""
        for chunk in self.chunks:
            if chunk.kind == "null":
                return chunk
        return None


def _serialize_chunk_width(width: int | timedelta | None) -> int | str | None:
    if width is None:
        return None
    if isinstance(width, timedelta):
        total_us = width // _ONE_MICROSECOND
        return f"timedelta_us:{total_us}"
    return width


def _serialize_boundary(value: BoundaryValue | None) -> int | str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return f"datetime:{value.isoformat()}"
    return value


def _serialize_columns(columns: tuple[ColumnSelection, ...]) -> list[dict[str, str | None]]:
    return [
        {
            "source_alias": col.source_alias,
            "source_column": col.source_column,
            "output_name": col.output_name,
        }
        for col in columns
    ]


def _serialize_joins(joins: tuple[JoinConfig, ...]) -> list[dict[str, object]]:
    return [
        {
            "type": join.join_type,
            "owner": join.owner,
            "table_name": join.table_name,
            "alias": join.alias,
            "on": [
                {
                    "left_alias": cond.left_alias,
                    "left_column": cond.left_column,
                    "right_alias": cond.right_alias,
                    "right_column": cond.right_column,
                }
                for cond in join.on
            ],
        }
        for join in joins
    ]


def compute_table_config_hash(table: TableConfig) -> str:
    """Compute a deterministic SHA-256 hash of chunking-relevant table configuration."""
    payload: dict[str, object] = {
        "owner": table.owner,
        "table_name": table.table_name,
        "mode": table.mode,
        "split_key": table.split_key,
        "split_key_type": table.split_key_type,
        "chunk_width": _serialize_chunk_width(table.chunk_width),
        "include_null_chunk": table.include_null_chunk,
        "range_start": _serialize_boundary(table.range_start),
        "range_end": _serialize_boundary(table.range_end),
    }
    if table.alias is not None:
        payload["alias"] = table.alias
    if table.columns:
        payload["columns"] = _serialize_columns(table.columns)
    if table.joins:
        payload["joins"] = _serialize_joins(table.joins)
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _is_strict_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _build_contiguous_chunks(
    max_val: BoundaryValue,
    span: int,
    step: int,
    max_range_chunks: int,
    advance: Callable[[int], BoundaryValue],
) -> tuple[ChunkSpec, ...]:
    if span < 0:
        raise ConfigurationError("max boundary must be greater than or equal to min boundary")
    count = 1 if span == 0 else (span + step - 1) // step
    if count > max_range_chunks:
        raise MaxChunksExceededError(
            f"planned chunk count {count} exceeds max_chunks limit {max_range_chunks}"
        )
    chunks: list[ChunkSpec] = []
    for idx in range(count):
        start = advance(idx)
        is_final = idx == count - 1
        end = max_val if is_final else advance(idx + 1)
        chunks.append(
            ChunkSpec(
                chunk_id=f"c{idx + 1:06d}",
                kind="range",
                start=start,
                end=end,
                is_final=is_final,
            )
        )
    return tuple(chunks)


def _build_range_chunks(
    table: TableConfig,
    min_val: BoundaryValue,
    max_val: BoundaryValue,
    max_range_chunks: int,
) -> tuple[ChunkSpec, ...]:
    if table.split_key_type == "int":
        width = table.chunk_width
        if not _is_strict_int(min_val) or not _is_strict_int(max_val) or not _is_strict_int(width):
            raise ConfigurationError(f"table {table.full_name}: expected int boundaries")
        return _build_contiguous_chunks(
            max_val=max_val,
            span=max_val - min_val,
            step=width,
            max_range_chunks=max_range_chunks,
            advance=lambda idx: min_val + width * idx,
        )

    dt_width = table.chunk_width
    if (
        not isinstance(min_val, datetime)
        or not isinstance(max_val, datetime)
        or not isinstance(dt_width, timedelta)
    ):
        raise ConfigurationError(f"table {table.full_name}: expected datetime boundaries")
    return _build_contiguous_chunks(
        max_val=max_val,
        span=(max_val - min_val) // _ONE_MICROSECOND,
        step=dt_width // _ONE_MICROSECOND,
        max_range_chunks=max_range_chunks,
        advance=lambda idx: min_val + dt_width * idx,
    )


def _build_verified_chunk_plan(
    table: TableConfig,
    config_hash: str,
    chunks: tuple[ChunkSpec, ...],
    initial_min: BoundaryValue | None = None,
    initial_max: BoundaryValue | None = None,
) -> ChunkPlan:
    plan = ChunkPlan(
        table=table.identifier,
        config_hash=config_hash,
        mode=table.mode,
        initial_min=initial_min,
        initial_max=initial_max,
        chunks=chunks,
    )
    verify_chunk_continuity(plan)
    return plan


def _build_full_plan(table: TableConfig, config_hash: str) -> ChunkPlan:
    full_chunk = ChunkSpec(chunk_id="full", kind="full", start=None, end=None, is_final=True)
    return _build_verified_chunk_plan(table, config_hash, (full_chunk,))


def _build_chunked_plan(
    table: TableConfig,
    config_hash: str,
    min_val: BoundaryValue | None,
    max_val: BoundaryValue | None,
    max_chunks: int,
) -> ChunkPlan:
    null_suffix: tuple[ChunkSpec, ...] = (
        (ChunkSpec(chunk_id="null", kind="null", start=None, end=None, is_final=False),)
        if table.include_null_chunk
        else ()
    )
    if min_val is None and max_val is None:
        if len(null_suffix) > max_chunks:
            raise MaxChunksExceededError(
                f"planned chunk count {len(null_suffix)} exceeds max_chunks limit {max_chunks}"
            )
        return _build_verified_chunk_plan(table, config_hash, null_suffix)

    if min_val is None or max_val is None:
        raise ConfigurationError(
            f"table {table.full_name}: min_val and max_val must both be None or both be set"
        )

    max_range_chunks = max_chunks - len(null_suffix)
    if max_range_chunks <= 0:
        raise MaxChunksExceededError(
            f"planned chunk count exceeds max_chunks limit {max_chunks}"
        )

    range_chunks = _build_range_chunks(table, min_val, max_val, max_range_chunks)
    return _build_verified_chunk_plan(
        table, config_hash, (*range_chunks, *null_suffix), min_val, max_val
    )


def build_chunk_plan(
    table: TableConfig,
    min_val: BoundaryValue | None,
    max_val: BoundaryValue | None,
    max_chunks: int,
) -> ChunkPlan:
    """Build and verify a deterministic ChunkPlan for a table."""
    if not _is_strict_int(max_chunks) or max_chunks <= 0:
        raise ConfigurationError("max_chunks must be a positive integer")

    config_hash = compute_table_config_hash(table)
    if table.mode == "full":
        return _build_full_plan(table, config_hash)
    return _build_chunked_plan(table, config_hash, min_val, max_val, max_chunks)


def _verify_range_pair(prev: ChunkSpec, curr: ChunkSpec) -> None:
    if prev.end != curr.start:
        raise DomainError(
            f"chunk boundary discontinuity between {prev.chunk_id} and {curr.chunk_id}"
        )


def _is_valid_range_order(
    chunk_id: str, start: BoundaryValue, end: BoundaryValue, is_final: bool
) -> bool:
    if _is_strict_int(start) and _is_strict_int(end):
        return start <= end if is_final else start < end
    if isinstance(start, datetime) and isinstance(end, datetime):
        return start <= end if is_final else start < end
    raise DomainError(f"range chunk {chunk_id} has mismatched boundary types")


def _verify_range_bounds(chunk: ChunkSpec) -> None:
    if chunk.start is None or chunk.end is None:
        raise DomainError(f"range chunk {chunk.chunk_id} must define start and end")
    if not _is_valid_range_order(chunk.chunk_id, chunk.start, chunk.end, chunk.is_final):
        raise DomainError(f"range chunk {chunk.chunk_id} has invalid boundary ordering")


def verify_chunk_continuity(plan: ChunkPlan) -> None:
    """Verify that a ChunkPlan has no gaps, overlaps, or invalid final boundaries."""
    if plan.mode == "full":
        if len(plan.chunks) != 1 or plan.chunks[0].kind != "full":
            raise DomainError("full mode plan must contain exactly one 'full' chunk")
        return

    null_chunks = [c for c in plan.chunks if c.kind == "null"]
    if len(null_chunks) > 1:
        raise DomainError("chunked plan must contain at most one 'null' chunk")
    if null_chunks and (null_chunks[0].start is not None or null_chunks[0].end is not None):
        raise DomainError("null chunk must not define start or end boundaries")

    ranges = plan.range_chunks
    if plan.initial_min is None and plan.initial_max is None:
        if ranges:
            raise DomainError("empty table plan must not contain range chunks")
        return

    if not ranges:
        raise DomainError("non-empty chunked plan must contain at least one range chunk")
    if ranges[0].start != plan.initial_min:
        raise DomainError("first range chunk start does not match initial_min")
    if ranges[-1].end != plan.initial_max or not ranges[-1].is_final:
        raise DomainError("last range chunk must end at initial_max with is_final=True")

    for idx, chunk in enumerate(ranges):
        if idx < len(ranges) - 1 and chunk.is_final:
            raise DomainError(f"non-final range chunk {chunk.chunk_id} marked is_final=True")
        _verify_range_bounds(chunk)
        if idx > 0:
            _verify_range_pair(ranges[idx - 1], chunk)
