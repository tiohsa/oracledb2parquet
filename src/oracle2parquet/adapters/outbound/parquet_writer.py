"""PyArrow ZSTD Parquet v2.6 writer with staged atomic promotion and footer verification."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from oracle2parquet.domain.errors import RowCountMismatchError
from oracle2parquet.domain.ports import (
    ChunkFileRecord,
    ChunkWriteRequest,
    ChunkWriteResult,
    DiskSpaceMonitorPort,
)
from oracle2parquet.domain.schema import ArrowColumnType
from oracle2parquet.infrastructure.fs import (
    atomic_replace,
    fsync_dir,
    fsync_file,
    remove_tree_if_exists,
)

PARQUET_COMPRESSION = "zstd"
PARQUET_VERSION = "2.6"


@dataclass(frozen=True, slots=True)
class _StagedPart:
    file_name: str
    staged_path: Path
    byte_size: int


def _to_pyarrow_type(col_type: ArrowColumnType) -> pa.DataType:
    if col_type.kind == "int64":
        return pa.int64()
    if col_type.kind == "float64":
        return pa.float64()
    if col_type.kind == "decimal128":
        if col_type.precision is None or col_type.scale is None:
            raise ValueError("decimal128 requires explicit precision and scale")
        return pa.decimal128(col_type.precision, col_type.scale)
    if col_type.kind == "timestamp_us":
        return pa.timestamp("us")
    if col_type.kind == "string":
        return pa.string()
    raise ValueError(f"unsupported ArrowColumnType kind: {col_type.kind!r}")


def _build_arrow_schema(schema: tuple[tuple[str, ArrowColumnType], ...]) -> pa.Schema:
    return pa.schema([pa.field(name, _to_pyarrow_type(col_type)) for name, col_type in schema])


def _rows_to_table(
    rows: Sequence[Sequence[object]],
    arrow_schema: pa.Schema,
) -> pa.Table:
    col_count = len(arrow_schema)
    columns: list[list[object]] = [[] for _ in range(col_count)]
    for row in rows:
        for idx in range(col_count):
            columns[idx].append(row[idx])
    arrays = [
        pa.array(column_values, type=arrow_schema.field(idx).type)
        for idx, column_values in enumerate(columns)
    ]
    return pa.Table.from_arrays(arrays, schema=arrow_schema)


def _read_parquet_footer_rows(path: Path) -> int:
    return int(pq.read_metadata(path).num_rows)


class _PartFileSession:
    """Manages staged Parquet part files and rotation for a single chunk."""

    def __init__(
        self,
        request: ChunkWriteRequest,
        arrow_schema: pa.Schema,
        disk_monitor: DiskSpaceMonitorPort | None,
        required_free_bytes: int,
    ) -> None:
        self._request = request
        self._arrow_schema = arrow_schema
        self._disk_monitor = disk_monitor
        self._required_free_bytes = required_free_bytes
        self.table_dir = request.output_dir / request.table.qualified_name
        self.staging_dir = self.table_dir / ".staging" / request.chunk.chunk_id
        self._writer: pq.ParquetWriter | None = None
        self._tmp_path: Path | None = None
        self._file_name: str | None = None
        self._part_index = 0
        self._part_rows = 0
        self.staged_parts: list[_StagedPart] = []

    def _check_disk_space(self) -> None:
        if self._disk_monitor is not None and self._required_free_bytes > 0:
            self._disk_monitor.ensure_free_space(self.table_dir, self._required_free_bytes)

    def _open_next_part(self) -> tuple[pq.ParquetWriter, Path]:
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        self._part_index += 1
        prefix = f"{self._request.table.file_prefix}_{self._request.chunk.chunk_id}"
        file_name = f"{prefix}_part{self._part_index:06d}.parquet"
        tmp_path = self.staging_dir / f"{file_name}.tmp"
        writer = pq.ParquetWriter(
            str(tmp_path),
            self._arrow_schema,
            compression=PARQUET_COMPRESSION,
            version=PARQUET_VERSION,
        )
        self._writer = writer
        self._tmp_path = tmp_path
        self._file_name = file_name
        self._part_rows = 0
        return writer, tmp_path

    def _ensure_open_writer(self) -> tuple[pq.ParquetWriter, Path]:
        if self._writer is not None and self._tmp_path is not None:
            return self._writer, self._tmp_path
        return self._open_next_part()

    def finalize_current_part(self) -> None:
        """Close, fsync, and rename the active .parquet.tmp file inside staging."""
        if self._writer is None or self._tmp_path is None or self._file_name is None:
            return
        writer = self._writer
        tmp_path = self._tmp_path
        file_name = self._file_name
        self._writer = None
        self._tmp_path = None
        self._file_name = None
        self._part_rows = 0
        writer.close()
        fsync_file(tmp_path)
        staged_final = self.staging_dir / file_name
        atomic_replace(tmp_path, staged_final)
        self.staged_parts.append(
            _StagedPart(
                file_name=file_name,
                staged_path=staged_final,
                byte_size=staged_final.stat().st_size,
            )
        )

    def write_rows(self, rows: Sequence[Sequence[object]]) -> None:
        """Write a non-empty row batch, rotating parts on row or compressed-byte limits."""
        offset = 0
        total = len(rows)
        max_rows = self._request.max_part_rows
        while offset < total:
            self._check_disk_space()
            writer, tmp_path = self._ensure_open_writer()
            remaining_in_part = max(1, max_rows - self._part_rows)
            chunk_slice = rows[offset : offset + remaining_in_part]
            writer.write_table(_rows_to_table(chunk_slice, self._arrow_schema))
            self._part_rows += len(chunk_slice)
            offset += len(chunk_slice)
            compressed_bytes = tmp_path.stat().st_size
            if (
                self._part_rows >= max_rows
                or compressed_bytes >= self._request.max_part_bytes
            ):
                self.finalize_current_part()

    def abort_open_writer(self) -> None:
        """Close any open ParquetWriter handle on error without promoting files."""
        if self._writer is not None:
            self._writer.close()
            self._writer = None


class PyArrowParquetWriter:
    """ParquetWriterPort writing ZSTD Parquet v2.6 via staging with footer verification."""

    def __init__(
        self,
        disk_monitor: DiskSpaceMonitorPort | None = None,
        required_free_bytes: int = 0,
        footer_row_reader: Callable[[Path], int] = _read_parquet_footer_rows,
    ) -> None:
        self._disk_monitor = disk_monitor
        self._required_free_bytes = required_free_bytes
        self._footer_row_reader = footer_row_reader

    def write_chunk(
        self,
        request: ChunkWriteRequest,
        batches: Iterator[Sequence[Sequence[object]]],
    ) -> ChunkWriteResult:
        """Write batches to staged Parquet files, verify footer rows, and promote atomically."""
        arrow_schema = _build_arrow_schema(request.schema)
        session = _PartFileSession(
            request=request,
            arrow_schema=arrow_schema,
            disk_monitor=self._disk_monitor,
            required_free_bytes=self._required_free_bytes,
        )
        fetched_rows = self._write_batches(session, batches)

        if fetched_rows == 0:
            remove_tree_if_exists(session.staging_dir)
            return ChunkWriteResult(row_count=0, files=())

        records = self._verify_footers(request, session.staged_parts, fetched_rows)
        self._promote_parts(session)
        return ChunkWriteResult(row_count=fetched_rows, files=records)

    @staticmethod
    def _write_batches(
        session: _PartFileSession,
        batches: Iterator[Sequence[Sequence[object]]],
    ) -> int:
        fetched_rows = 0
        try:
            for batch in batches:
                if not batch:
                    continue
                fetched_rows += len(batch)
                session.write_rows(batch)
            session.finalize_current_part()
        except Exception:
            session.abort_open_writer()
            raise
        return fetched_rows

    def _verify_footers(
        self,
        request: ChunkWriteRequest,
        staged_parts: list[_StagedPart],
        fetched_rows: int,
    ) -> tuple[ChunkFileRecord, ...]:
        records: list[ChunkFileRecord] = []
        footer_total = 0
        for part in staged_parts:
            part_rows = self._footer_row_reader(part.staged_path)
            footer_total += part_rows
            records.append(
                ChunkFileRecord(
                    file_name=part.file_name,
                    byte_size=part.byte_size,
                    row_count=part_rows,
                )
            )
        if footer_total != fetched_rows:
            raise RowCountMismatchError(
                f"footer row count mismatch for {request.table.qualified_name} "
                f"chunk {request.chunk.chunk_id}: "
                f"fetched={fetched_rows}, parquet_footer={footer_total}"
            )
        return tuple(records)

    def _promote_parts(self, session: _PartFileSession) -> None:
        session.table_dir.mkdir(parents=True, exist_ok=True)
        for part in session.staged_parts:
            atomic_replace(part.staged_path, session.table_dir / part.file_name)
        fsync_dir(session.table_dir)
        remove_tree_if_exists(session.staging_dir)

    def release_memory(self) -> None:
        """Release unused Arrow memory pool allocations between chunks."""
        pa.default_memory_pool().release_unused()
