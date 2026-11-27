"""Integration tests for ExtractTableUseCase with real SQLite + real PyArrow."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from oracle2parquet.adapters.outbound.in_memory_extraction import (
    FsChunkCleaner,
    InMemoryChunkReader,
    InMemoryDiskSpaceMonitor,
    RecordingBackoff,
)
from oracle2parquet.adapters.outbound.parquet_writer import PyArrowParquetWriter
from oracle2parquet.adapters.outbound.sqlite_state_repository import SqliteStateRepository
from oracle2parquet.application.extraction import (
    ExtractTableDeps,
    ExtractTableInput,
    ExtractTableUseCase,
)
from oracle2parquet.domain.chunking import ChunkSpec, build_chunk_plan
from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.errors import (
    DiskSpaceExhaustedError,
    ExtractionAbortedError,
    PermanentOracleError,
    TransientOracleError,
)
from oracle2parquet.domain.schema import ArrowColumnType, ColumnSpec
from oracle2parquet.infrastructure.signals import StopCoordinator


def _make_chunked_input(tmp_path: Path, parallelism: int = 1) -> ExtractTableInput:
    table = TableConfig(
        owner="APP",
        table_name="EVENTS",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=10,
        include_null_chunk=True,
    )
    cols = (ColumnSpec("ID", "NUMBER", 18, 0), ColumnSpec("NAME", "VARCHAR2"))
    schema = (("ID", ArrowColumnType("int64")), ("NAME", ArrowColumnType("string")))
    plan = build_chunk_plan(table, min_val=0, max_val=20, max_chunks=10)
    return ExtractTableInput(
        table=table,
        columns=cols,
        arrow_schema=schema,
        chunk_plan=plan,
        output_dir=tmp_path / "output",
        parallelism=parallelism,
        max_part_rows=100,
        max_part_bytes=1024 * 1024,
        disk_free_threshold_bytes=1024,
        max_retries=2,
        retry_backoff_seconds=1.0,
    )


def test_extracts_range_chunks_in_parallel_then_serial_null_phase(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=2)
    reader = InMemoryChunkReader(
        {"c000001": [[[1, "a"], [2, "b"]]], "c000002": [[[11, "c"]]], "null": [[[None, "n"]]]}
    )
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = ExtractTableDeps(
            state_repo=repo,
            chunk_reader=reader,
            parquet_writer=PyArrowParquetWriter(),
            disk_monitor=InMemoryDiskSpaceMonitor(100 * 1024 * 1024),
            backoff=RecordingBackoff(),
            chunk_cleaner=FsChunkCleaner(),
        )
        out = ExtractTableUseCase(deps).execute(req)
        run = repo.get_table_run(req.table.identifier)

    assert out.total_rows == 4
    assert out.completed_chunks == 3
    assert reader.call_order[-1] == "null"
    assert run is not None
    assert run.status == "completed"


def test_retries_transient_error_with_backoff_and_no_duplicates(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)

    def _flaky(_chunk: ChunkSpec, attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        if attempt == 1:
            yield [[1, "partial"]]
            raise TransientOracleError("ORA-03113: connection lost")
        yield [[1, "a"], [2, "b"]]

    reader = InMemoryChunkReader({"c000001": _flaky, "c000002": [[[11, "c"]]], "null": []})
    backoff = RecordingBackoff()
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = ExtractTableDeps(
            state_repo=repo,
            chunk_reader=reader,
            parquet_writer=PyArrowParquetWriter(),
            disk_monitor=InMemoryDiskSpaceMonitor(100 * 1024 * 1024),
            backoff=backoff,
            chunk_cleaner=FsChunkCleaner(),
        )
        out = ExtractTableUseCase(deps).execute(req)

    parquets = list((req.output_dir / "APP.EVENTS").glob("*.parquet"))
    actual_rows = sum(pq.read_metadata(p).num_rows for p in parquets)
    assert out.total_rows == 3
    assert actual_rows == 3
    assert backoff.sleeps == [1.0]


def test_permanent_error_fails_immediately_without_retry(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)

    def _perm(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        raise PermanentOracleError("ORA-00942: table or view does not exist")
        yield []

    reader = InMemoryChunkReader({"c000001": _perm})
    backoff = RecordingBackoff()
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = ExtractTableDeps(
            state_repo=repo,
            chunk_reader=reader,
            parquet_writer=PyArrowParquetWriter(),
            disk_monitor=InMemoryDiskSpaceMonitor(100 * 1024 * 1024),
            backoff=backoff,
            chunk_cleaner=FsChunkCleaner(),
        )
        with pytest.raises(PermanentOracleError, match="ORA-00942"):
            ExtractTableUseCase(deps).execute(req)
        chunks = {c.chunk.chunk_id: c.status for c in repo.list_chunks(req.table.identifier)}

    assert backoff.sleeps == []
    assert reader.attempt_counts["c000001"] == 1
    assert chunks["c000001"] == "failed"


def test_signal_abort_resets_chunk_to_pending_and_resume_completes(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)
    coord = StopCoordinator()

    def _abort_on_second(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        coord.request_stop("signal", "SIGTERM received")
        yield [[11, "aborted"]]

    reader1 = InMemoryChunkReader({"c000001": [[[1, "a"]]], "c000002": _abort_on_second})
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps1 = ExtractTableDeps(
            repo, reader1, PyArrowParquetWriter(), InMemoryDiskSpaceMonitor(10**9),
            RecordingBackoff(), stop_controller=coord, chunk_cleaner=FsChunkCleaner(),
        )
        with pytest.raises(ExtractionAbortedError, match="SIGTERM"):
            ExtractTableUseCase(deps1).execute(req)

        reader2 = InMemoryChunkReader({"c000002": [[[11, "c"]]], "null": []})
        deps2 = ExtractTableDeps(
            repo, reader2, PyArrowParquetWriter(), InMemoryDiskSpaceMonitor(10**9),
            RecordingBackoff(), chunk_cleaner=FsChunkCleaner(),
        )
        out = ExtractTableUseCase(deps2).execute(req)

    assert out.skipped_chunks == 1
    assert out.total_rows == 2
    assert not (req.output_dir / "APP.EVENTS" / ".staging" / "c000002").exists()


def test_disk_guard_takes_priority_over_signal_stop(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)
    coord = StopCoordinator()
    coord.request_stop("signal", "SIGTERM")
    coord.request_stop("disk_guard", "low disk space")

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = ExtractTableDeps(
            state_repo=repo,
            chunk_reader=InMemoryChunkReader({}),
            parquet_writer=PyArrowParquetWriter(),
            disk_monitor=InMemoryDiskSpaceMonitor(10**9),
            backoff=RecordingBackoff(),
            stop_controller=coord,
            chunk_cleaner=FsChunkCleaner(),
        )
        with pytest.raises(DiskSpaceExhaustedError, match="low disk space"):
            ExtractTableUseCase(deps).execute(req)
