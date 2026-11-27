"""In-memory and filesystem test doubles for extraction use-case tests."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from pathlib import Path

from oracle2parquet.domain.chunking import BoundaryValue, ChunkSpec
from oracle2parquet.domain.errors import DiskSpaceExhaustedError
from oracle2parquet.domain.schema import ColumnSpec, TableIdentifier
from oracle2parquet.infrastructure.fs import remove_tree_if_exists, unlink_if_exists

BatchSource = (
    Sequence[Sequence[Sequence[object]]]
    | Callable[[ChunkSpec, int], Iterator[Sequence[Sequence[object]]]]
)


class InMemoryChunkReader:
    """Configurable ChunkReaderPort double supporting scripted failures and call tracking."""

    def __init__(
        self,
        chunk_batches: dict[str, BatchSource] | None = None,
        total_row_count: int = 0,
        table_row_counts: dict[TableIdentifier, int] | None = None,
    ) -> None:
        self._chunk_batches = dict(chunk_batches or {})
        self._total_row_count = total_row_count
        self._table_row_counts = dict(table_row_counts) if table_row_counts is not None else None
        self.call_order: list[str] = []
        self.attempt_counts: dict[str, int] = {}
        self.count_calls: list[
            tuple[
                TableIdentifier,
                str | None,
                BoundaryValue | None,
                BoundaryValue | None,
                bool,
            ]
        ] = []

    def read_chunk(
        self,
        table: TableIdentifier,
        columns: tuple[ColumnSpec, ...],
        chunk: ChunkSpec,
        fetch_size: int,
    ) -> Iterator[Sequence[Sequence[object]]]:
        """Yield batches for chunk or execute scripted callback."""
        _ = (table, columns, fetch_size)
        self.call_order.append(chunk.chunk_id)
        attempt = self.attempt_counts.get(chunk.chunk_id, 0) + 1
        self.attempt_counts[chunk.chunk_id] = attempt
        source = self._chunk_batches.get(chunk.chunk_id, ())
        if callable(source):
            yield from source(chunk, attempt)
            return
        yield from source

    def count_rows(
        self,
        table: TableIdentifier,
        *,
        split_key: str | None = None,
        range_start: BoundaryValue | None = None,
        range_end: BoundaryValue | None = None,
        include_null_chunk: bool = False,
    ) -> int:
        """Record call arguments and return configured row count."""
        self.count_calls.append((table, split_key, range_start, range_end, include_null_chunk))
        if self._table_row_counts is not None and table in self._table_row_counts:
            return self._table_row_counts[table]
        return self._total_row_count


class RecordingBackoff:
    """BackoffPort double that records sleep durations without blocking."""

    def __init__(self) -> None:
        self.sleeps: list[float] = []

    def sleep(self, seconds: float) -> None:
        """Record requested sleep duration."""
        self.sleeps.append(seconds)


class InMemoryDiskSpaceMonitor:
    """DiskSpaceMonitorPort double with mutable available byte count."""

    def __init__(self, available_bytes: int) -> None:
        self.available_bytes = available_bytes

    def ensure_free_space(self, path: Path, required_bytes: int) -> int:
        """Raise DiskSpaceExhaustedError when available_bytes < required_bytes."""
        if self.available_bytes < required_bytes:
            raise DiskSpaceExhaustedError(
                f"insufficient free disk space at {path}: "
                f"available={self.available_bytes}, required={required_bytes}"
            )
        return self.available_bytes


class FsChunkCleaner:
    """Per-chunk staging and unpromoted part cleaner for retry/abort safety."""

    def cleanup_chunk(self, table: TableIdentifier, chunk_id: str, output_dir: Path) -> None:
        """Delete .staging/<chunk_id>/ and any unpromoted part files for chunk_id."""
        table_dir = output_dir / table.qualified_name
        remove_tree_if_exists(table_dir / ".staging" / chunk_id)
        if not table_dir.exists():
            return
        prefix = f"{table.file_prefix}_{chunk_id}_part"
        for candidate in table_dir.glob(f"{prefix}*.parquet"):
            unlink_if_exists(candidate)
        for candidate in table_dir.glob(f"{prefix}*.parquet.tmp"):
            unlink_if_exists(candidate)
