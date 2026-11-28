"""Integration tests for ExtractTableUseCase with real SQLite + real PyArrow."""

from __future__ import annotations

import io
import logging
from collections.abc import Iterator, Sequence
from dataclasses import replace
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


def _make_deps(
    repo: SqliteStateRepository,
    reader: InMemoryChunkReader,
    *,
    disk_bytes: int = 100 * 1024**3,
    backoff: RecordingBackoff | None = None,
    stop_controller: StopCoordinator | None = None,
) -> ExtractTableDeps:
    return ExtractTableDeps(
        state_repo=repo,
        chunk_reader=reader,
        parquet_writer=PyArrowParquetWriter(),
        disk_monitor=InMemoryDiskSpaceMonitor(disk_bytes),
        backoff=backoff or RecordingBackoff(),
        stop_controller=stop_controller,
        chunk_cleaner=FsChunkCleaner(),
    )


def _make_test_logger(level: int = logging.DEBUG) -> tuple[logging.Logger, io.StringIO]:
    buf = io.StringIO()
    logger = logging.getLogger(f"test.extraction.{id(buf)}")
    logger.handlers.clear()
    logger.setLevel(level)
    logger.propagate = False
    handler = logging.StreamHandler(buf)
    handler.setFormatter(logging.Formatter("%(levelname)s:%(message)s"))
    logger.addHandler(handler)
    return logger, buf


def test_disk_guard_takes_priority_over_signal_stop(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)
    coord = StopCoordinator()
    coord.request_stop("signal", "SIGTERM")
    coord.request_stop("disk_guard", "low disk space")

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = _make_deps(repo, InMemoryChunkReader({}), stop_controller=coord)
        with pytest.raises(DiskSpaceExhaustedError, match="low disk space"):
            ExtractTableUseCase(deps).execute(req)


def test_extracts_full_mode_table_to_parquet(tmp_path: Path) -> None:
    table = TableConfig(owner="APP", table_name="SMALL", mode="full")
    cols = (ColumnSpec("ID", "NUMBER", 18, 0), ColumnSpec("NAME", "VARCHAR2"))
    schema = (("ID", ArrowColumnType("int64")), ("NAME", ArrowColumnType("string")))
    req = ExtractTableInput(
        table=table,
        columns=cols,
        arrow_schema=schema,
        chunk_plan=build_chunk_plan(table, min_val=None, max_val=None, max_chunks=10),
        output_dir=tmp_path / "output",
    )
    reader = InMemoryChunkReader({"full": [[[1, "a"], [2, "b"]]]})
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        out = ExtractTableUseCase(_make_deps(repo, reader)).execute(req)
        run = repo.get_table_run(table.identifier)

    parquets = list((req.output_dir / "APP.SMALL").glob("*.parquet"))
    assert (out.total_rows, out.completed_chunks, out.skipped_chunks) == (2, 1, 0)
    assert len(parquets) == 1
    assert run is not None
    assert run.status == "completed"


def test_transient_error_exhausts_retries_with_exponential_backoff(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)

    def _always_fail(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        raise TransientOracleError("ORA-03113: end-of-file on communication channel")
        yield []

    reader = InMemoryChunkReader({"c000001": _always_fail})
    backoff = RecordingBackoff()
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        with pytest.raises(TransientOracleError, match="ORA-03113"):
            ExtractTableUseCase(_make_deps(repo, reader, backoff=backoff)).execute(req)
        chunks = {c.chunk.chunk_id: c.status for c in repo.list_chunks(req.table.identifier)}

    assert backoff.sleeps == [1.0, 2.0]
    assert reader.attempt_counts["c000001"] == 3
    assert chunks["c000001"] == "failed"


def test_transient_error_skips_retry_when_already_stopped(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)
    coord = StopCoordinator()

    def _stop_and_fail(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        coord.request_stop("signal", "SIGTERM received")
        raise TransientOracleError("ORA-03113: connection lost")
        yield []

    reader = InMemoryChunkReader({"c000001": _stop_and_fail})
    backoff = RecordingBackoff()
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = _make_deps(repo, reader, backoff=backoff, stop_controller=coord)
        with pytest.raises(ExtractionAbortedError, match="SIGTERM"):
            ExtractTableUseCase(deps).execute(req)
        chunks = {c.chunk.chunk_id: c.status for c in repo.list_chunks(req.table.identifier)}

    assert backoff.sleeps == []
    assert reader.attempt_counts["c000001"] == 1
    assert chunks["c000001"] == "pending"


def test_disk_guard_mid_run_aborts_and_leaves_remaining_chunk_pending(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)
    coord = StopCoordinator()
    monitor = InMemoryDiskSpaceMonitor(100 * 1024 * 1024)

    def _fill_disk(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        yield [[1, "a"]]
        monitor.available_bytes = 100

    reader = InMemoryChunkReader({"c000001": _fill_disk, "c000002": [[[11, "b"]]]})
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = ExtractTableDeps(
            repo, reader, PyArrowParquetWriter(), monitor, RecordingBackoff(),
            stop_controller=coord, chunk_cleaner=FsChunkCleaner(),
        )
        with pytest.raises(DiskSpaceExhaustedError, match="insufficient free disk space"):
            ExtractTableUseCase(deps).execute(req)
        chunks = {c.chunk.chunk_id: c.status for c in repo.list_chunks(req.table.identifier)}

    assert coord.reason == "disk_guard"
    assert chunks["c000001"] == "completed"
    assert chunks["c000002"] == "pending"


def test_disk_exhausted_during_chunk_rolls_back_to_pending(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)
    coord = StopCoordinator()

    def _disk_fail(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        yield [[1, "partial"]]
        raise DiskSpaceExhaustedError("disk full during write")

    reader = InMemoryChunkReader({"c000001": _disk_fail})
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = _make_deps(repo, reader, stop_controller=coord)
        with pytest.raises(DiskSpaceExhaustedError, match="disk full during write"):
            ExtractTableUseCase(deps).execute(req)
        chunks = {c.chunk.chunk_id: c.status for c in repo.list_chunks(req.table.identifier)}

    assert coord.reason == "disk_guard"
    assert chunks["c000001"] == "pending"
    assert not (req.output_dir / "APP.EVENTS" / ".staging" / "c000001").exists()


def test_parallel_extraction_prioritizes_disk_guard_over_other_errors(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=2)
    coord = StopCoordinator()

    def _perm_err(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        raise PermanentOracleError("ORA-00942: table or view does not exist")
        yield []

    def _disk_err(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        raise DiskSpaceExhaustedError("disk space exhausted in worker")
        yield []

    reader = InMemoryChunkReader({"c000001": _perm_err, "c000002": _disk_err})
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = _make_deps(repo, reader, stop_controller=coord)
        with pytest.raises(DiskSpaceExhaustedError, match="disk space exhausted in worker"):
            ExtractTableUseCase(deps).execute(req)


def test_recovers_incomplete_chunks_and_produces_parquet_files(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)
    stale_dir = req.output_dir / "APP.EVENTS" / ".staging" / "c000001"
    stale_dir.mkdir(parents=True, exist_ok=True)
    (stale_dir / "stale.parquet.tmp").write_bytes(b"stale")
    reader = InMemoryChunkReader(
        {"c000001": [[[1, "a"]]], "c000002": [[[11, "b"]]], "null": []}
    )
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(req.chunk_plan)
        repo.mark_chunk_running(req.table.identifier, "c000001")
        out = ExtractTableUseCase(_make_deps(repo, reader)).execute(req)

    parquets = list((req.output_dir / "APP.EVENTS").glob("*.parquet"))
    assert out.recovered_chunks == ("c000001", "c000002", "null")
    assert out.skipped_chunks == 0
    assert out.completed_chunks == 3
    assert len(parquets) == 2
    assert not stale_dir.exists()


def test_logs_info_progress_and_elapsed_for_parallel_extraction(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=2)
    reader = InMemoryChunkReader(
        {"c000001": [[[1, "a"], [2, "b"]]], "c000002": [[[11, "c"]]], "null": [[[None, "n"]]]}
    )
    logger, buf = _make_test_logger(logging.INFO)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = replace(_make_deps(repo, reader), logger=logger)
        ExtractTableUseCase(deps).execute(req)

    output = buf.getvalue()
    assert (
        "INFO:starting extraction for APP.EVENTS: "
        "total=3 pending=3 skipped=0 recovered=3 parallelism=2"
    ) in output
    assert "INFO:[1/3] chunk " in output
    assert "INFO:[2/3] chunk " in output
    assert "INFO:[3/3] chunk null completed: rows=1 files=1 elapsed=" in output
    assert "DEBUG:" not in output


def test_logs_debug_attempts_and_warn_on_transient_retry(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)

    def _flaky(_chunk: ChunkSpec, attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        if attempt == 1:
            raise TransientOracleError("ORA-03113: connection lost")
        yield [[1, "a"]]

    reader = InMemoryChunkReader({"c000001": _flaky, "c000002": [[[11, "c"]]], "null": []})
    logger, buf = _make_test_logger(logging.DEBUG)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = replace(_make_deps(repo, reader), logger=logger)
        ExtractTableUseCase(deps).execute(req)

    output = buf.getvalue()
    assert "DEBUG:starting chunk c000001 (attempt 1/3)" in output
    assert (
        "WARNING:chunk c000001 transient error (attempt 1/3), retrying in 1.00s: ORA-03113"
        in output
    )
    assert "DEBUG:starting chunk c000001 (attempt 2/3)" in output
    assert "INFO:[1/3] chunk c000001 completed: rows=1 files=1 elapsed=" in output


def test_logs_warn_on_coordinated_stop_abort(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)
    coord = StopCoordinator()

    def _abort(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        coord.request_stop("signal", "SIGTERM received")
        yield [[1, "a"]]

    reader = InMemoryChunkReader({"c000001": _abort})
    logger, buf = _make_test_logger(logging.WARNING)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = replace(_make_deps(repo, reader, stop_controller=coord), logger=logger)
        with pytest.raises(ExtractionAbortedError, match="SIGTERM"):
            ExtractTableUseCase(deps).execute(req)

    output = buf.getvalue()
    assert "WARNING:chunk c000001 stopped/aborted: SIGTERM received" in output


def test_logs_error_on_permanent_failure(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)

    def _perm(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        raise PermanentOracleError("ORA-00942: table or view does not exist")
        yield []

    reader = InMemoryChunkReader({"c000001": _perm})
    logger, buf = _make_test_logger(logging.ERROR)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = replace(_make_deps(repo, reader), logger=logger)
        with pytest.raises(PermanentOracleError, match="ORA-00942"):
            ExtractTableUseCase(deps).execute(req)

    assert "ERROR:chunk c000001 failed: ORA-00942: table or view does not exist" in buf.getvalue()


def test_logs_error_on_exhausted_transient_retries(tmp_path: Path) -> None:
    req = _make_chunked_input(tmp_path, parallelism=1)

    def _always_fail(_chunk: ChunkSpec, _attempt: int) -> Iterator[Sequence[Sequence[object]]]:
        raise TransientOracleError("ORA-03113: end-of-file")
        yield []

    reader = InMemoryChunkReader({"c000001": _always_fail})
    logger, buf = _make_test_logger(logging.WARNING)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        deps = replace(_make_deps(repo, reader), logger=logger)
        with pytest.raises(TransientOracleError, match="ORA-03113"):
            ExtractTableUseCase(deps).execute(req)

    output = buf.getvalue()
    assert "WARNING:chunk c000001 transient error (attempt 1/3), retrying in 1.00s:" in output
    assert "WARNING:chunk c000001 transient error (attempt 2/3), retrying in 2.00s:" in output
    assert "ERROR:chunk c000001 failed: ORA-03113: end-of-file" in output
