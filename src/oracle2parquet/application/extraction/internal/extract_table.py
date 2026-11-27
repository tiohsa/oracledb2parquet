"""Internal implementation of ExtractTableUseCase."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol

from oracle2parquet.domain.chunking import ChunkPlan, ChunkSpec
from oracle2parquet.domain.config import (
    DEFAULT_BATCH_ROWS,
    DEFAULT_DISK_FREE_THRESHOLD_BYTES,
    DEFAULT_FETCH_SIZE,
    DEFAULT_MAX_PART_BYTES,
    DEFAULT_MAX_PART_ROWS,
    DEFAULT_MAX_RETRIES,
    DEFAULT_RETRY_BACKOFF_SECONDS,
    TableConfig,
)
from oracle2parquet.domain.errors import (
    DiskSpaceExhaustedError,
    ExtractionAbortedError,
    TransientOracleError,
)
from oracle2parquet.domain.ports import (
    BackoffPort,
    ChunkReaderPort,
    ChunkStateRecord,
    ChunkWriteRequest,
    DiskSpaceMonitorPort,
    ParquetWriterPort,
    StateRepositoryPort,
)
from oracle2parquet.domain.schema import ArrowColumnType, ColumnSpec, TableIdentifier


class StopControllerProtocol(Protocol):
    """Protocol for coordinated stop (satisfied by infrastructure.signals.StopCoordinator)."""

    @property
    def reason(self) -> Literal["none", "signal", "disk_guard"]:
        """Return highest-priority stop reason."""

    @property
    def error_message(self) -> str | None:
        """Return stop error message, if any."""

    def is_stopped(self) -> bool:
        """Return True if stop has been requested."""

    def request_stop(
        self,
        reason: Literal["signal", "disk_guard"],
        message: str | None = None,
    ) -> None:
        """Request coordinated stop with priority disk_guard > signal."""

    def cancel_active_connections(self) -> None:
        """Cancel all active database connections."""


class ChunkCleanupProtocol(Protocol):
    """Optional per-chunk artifact cleaner for safe parallel retries and aborts."""

    def cleanup_chunk(self, table: TableIdentifier, chunk_id: str, output_dir: Path) -> None:
        """Remove staging and unpromoted part files for a single chunk."""


@dataclass(frozen=True, slots=True)
class ExtractTableDeps:
    """Injected outbound port dependencies for ExtractTableUseCase."""

    state_repo: StateRepositoryPort
    chunk_reader: ChunkReaderPort
    parquet_writer: ParquetWriterPort
    disk_monitor: DiskSpaceMonitorPort
    backoff: BackoffPort
    stop_controller: StopControllerProtocol | None = None
    chunk_cleaner: ChunkCleanupProtocol | None = None


@dataclass(frozen=True, slots=True)
class ExtractTableInput:
    """Input DTO for ExtractTableUseCase."""

    table: TableConfig
    columns: tuple[ColumnSpec, ...]
    arrow_schema: tuple[tuple[str, ArrowColumnType], ...]
    chunk_plan: ChunkPlan
    output_dir: Path
    parallelism: int = 1
    fetch_size: int = DEFAULT_FETCH_SIZE
    batch_rows: int = DEFAULT_BATCH_ROWS
    max_part_rows: int = DEFAULT_MAX_PART_ROWS
    max_part_bytes: int = DEFAULT_MAX_PART_BYTES
    disk_free_threshold_bytes: int = DEFAULT_DISK_FREE_THRESHOLD_BYTES
    max_retries: int = DEFAULT_MAX_RETRIES
    retry_backoff_seconds: float = DEFAULT_RETRY_BACKOFF_SECONDS


@dataclass(frozen=True, slots=True)
class ExtractTableOutput:
    """Output summary DTO for ExtractTableUseCase."""

    table: TableIdentifier
    total_rows: int
    completed_chunks: int
    skipped_chunks: int
    recovered_chunks: tuple[str, ...]


class ExtractTableUseCase:
    """Orchestrate recovery, parallel range extraction, serial IS NULL phase, and stop control."""

    def __init__(self, deps: ExtractTableDeps) -> None:
        self._deps = deps

    def execute(self, request: ExtractTableInput) -> ExtractTableOutput:
        """Extract all non-completed chunks for a table and mark the table completed."""
        table_id = request.table.identifier
        self._deps.state_repo.save_plan(request.chunk_plan)
        recovered = self._deps.state_repo.recover_incomplete_chunks(table_id, request.output_dir)

        states = self._deps.state_repo.list_chunks(table_id)
        skipped_count = sum(1 for state in states if state.status == "completed")
        pending_main, pending_null = self._partition_pending_chunks(states)

        self._run_main_phase(request, pending_main)
        for null_chunk in pending_null:
            self._extract_chunk_with_retries(request, null_chunk)

        self._raise_if_stopped()
        self._deps.state_repo.mark_table_completed(table_id)
        final_states = self._deps.state_repo.list_chunks(table_id)
        return self._build_output(table_id, final_states, skipped_count, recovered)

    @staticmethod
    def _partition_pending_chunks(
        states: tuple[ChunkStateRecord, ...],
    ) -> tuple[list[ChunkSpec], list[ChunkSpec]]:
        pending_main: list[ChunkSpec] = []
        pending_null: list[ChunkSpec] = []
        for state in states:
            if state.status == "completed":
                continue
            if state.chunk.kind == "null":
                pending_null.append(state.chunk)
            else:
                pending_main.append(state.chunk)
        return pending_main, pending_null

    def _run_main_phase(
        self, request: ExtractTableInput, chunks: list[ChunkSpec]
    ) -> None:
        if not chunks:
            return
        if request.parallelism <= 1:
            for chunk in chunks:
                self._extract_chunk_with_retries(request, chunk)
            return
        self._run_chunks_parallel(request, chunks)

    def _run_chunks_parallel(
        self, request: ExtractTableInput, chunks: list[ChunkSpec]
    ) -> None:
        first_error: Exception | None = None
        with ThreadPoolExecutor(max_workers=request.parallelism) as pool:
            futures: list[Future[None]] = [
                pool.submit(self._extract_chunk_with_retries, request, chunk)
                for chunk in chunks
            ]
            for future in as_completed(futures):
                exc = future.exception()
                if isinstance(exc, Exception):
                    first_error = self._select_higher_priority_error(first_error, exc)
        if first_error is not None:
            self._raise_prioritized_error(first_error)

    def _extract_chunk_with_retries(
        self, request: ExtractTableInput, chunk: ChunkSpec
    ) -> None:
        table_id = request.table.identifier
        for attempt in range(request.max_retries + 1):
            self._raise_if_stopped()
            self._check_disk_space(request)
            if attempt > 0:
                self._cleanup_single_chunk(request, chunk.chunk_id)
            try:
                self._run_single_attempt(request, chunk)
                return
            except DiskSpaceExhaustedError as exc:
                self._handle_disk_exhausted(request, chunk.chunk_id, exc)
                raise
            except ExtractionAbortedError:
                self._reset_chunk_to_pending(request, chunk.chunk_id)
                self._raise_if_stopped()
                raise
            except TransientOracleError as exc:
                if self._handle_transient_error(request, chunk.chunk_id, attempt, exc):
                    continue
                raise
            except Exception as exc:
                self._deps.state_repo.mark_chunk_failed(table_id, chunk.chunk_id, str(exc))
                raise

    def _handle_transient_error(
        self,
        request: ExtractTableInput,
        chunk_id: str,
        attempt: int,
        exc: TransientOracleError,
    ) -> bool:
        table_id = request.table.identifier
        if self._is_stopped():
            self._reset_chunk_to_pending(request, chunk_id)
            self._raise_if_stopped()
        self._cleanup_single_chunk(request, chunk_id)
        if attempt < request.max_retries:
            self._deps.state_repo.mark_chunk_pending(table_id, chunk_id)
            self._deps.backoff.sleep(request.retry_backoff_seconds * (2**attempt))
            return True
        self._deps.state_repo.mark_chunk_failed(table_id, chunk_id, str(exc))
        return False

    def _run_single_attempt(
        self, request: ExtractTableInput, chunk: ChunkSpec
    ) -> None:
        table_id = request.table.identifier
        self._deps.state_repo.mark_chunk_running(table_id, chunk.chunk_id)
        write_request = ChunkWriteRequest(
            table=table_id,
            chunk=chunk,
            schema=request.arrow_schema,
            output_dir=request.output_dir,
            max_part_rows=request.max_part_rows,
            max_part_bytes=request.max_part_bytes,
        )
        try:
            raw_batches = self._deps.chunk_reader.read_chunk(
                table_id, request.columns, chunk, request.fetch_size
            )
            checked_batches = self._guard_batches(raw_batches)
            write_result = self._deps.parquet_writer.write_chunk(
                write_request, checked_batches
            )
            self._raise_if_stopped()
            self._deps.state_repo.mark_chunk_completed(
                table_id, chunk.chunk_id, write_result
            )
        finally:
            self._deps.parquet_writer.release_memory()

    def _guard_batches(
        self, batches: Iterator[Sequence[Sequence[object]]]
    ) -> Iterator[Sequence[Sequence[object]]]:
        for batch in batches:
            self._raise_if_stopped()
            yield batch

    def _check_disk_space(self, request: ExtractTableInput) -> None:
        required = request.disk_free_threshold_bytes + (
            request.parallelism * request.max_part_bytes
        )
        try:
            self._deps.disk_monitor.ensure_free_space(request.output_dir, required)
        except DiskSpaceExhaustedError as exc:
            self._trigger_disk_guard_stop(exc)
            raise

    def _handle_disk_exhausted(
        self, request: ExtractTableInput, chunk_id: str, exc: DiskSpaceExhaustedError
    ) -> None:
        self._trigger_disk_guard_stop(exc)
        self._reset_chunk_to_pending(request, chunk_id)

    def _trigger_disk_guard_stop(self, exc: DiskSpaceExhaustedError) -> None:
        if self._deps.stop_controller is not None:
            self._deps.stop_controller.request_stop("disk_guard", str(exc))
            self._deps.stop_controller.cancel_active_connections()

    def _reset_chunk_to_pending(self, request: ExtractTableInput, chunk_id: str) -> None:
        self._cleanup_single_chunk(request, chunk_id)
        self._deps.state_repo.mark_chunk_pending(request.table.identifier, chunk_id)

    def _cleanup_single_chunk(self, request: ExtractTableInput, chunk_id: str) -> None:
        if self._deps.chunk_cleaner is not None:
            self._deps.chunk_cleaner.cleanup_chunk(
                request.table.identifier, chunk_id, request.output_dir
            )
        elif request.parallelism <= 1:
            self._deps.state_repo.recover_incomplete_chunks(
                request.table.identifier, request.output_dir
            )

    def _is_stopped(self) -> bool:
        return (
            self._deps.stop_controller is not None
            and self._deps.stop_controller.is_stopped()
        )

    def _raise_if_stopped(self) -> None:
        stop_controller = self._deps.stop_controller
        if stop_controller is None or not stop_controller.is_stopped():
            return
        if stop_controller.reason == "disk_guard":
            raise DiskSpaceExhaustedError(
                stop_controller.error_message
                or "disk space guard triggered coordinated stop"
            )
        raise ExtractionAbortedError(
            stop_controller.error_message or "extraction aborted by stop signal"
        )

    def _select_higher_priority_error(
        self, current: Exception | None, candidate: Exception
    ) -> Exception:
        if current is None or isinstance(candidate, DiskSpaceExhaustedError):
            return candidate
        return current

    def _raise_prioritized_error(self, error: Exception) -> None:
        stop_controller = self._deps.stop_controller
        if stop_controller is not None and stop_controller.reason == "disk_guard":
            raise DiskSpaceExhaustedError(
                stop_controller.error_message or str(error)
            ) from error
        raise error

    @staticmethod
    def _build_output(
        table_id: TableIdentifier,
        final_states: tuple[ChunkStateRecord, ...],
        skipped_count: int,
        recovered: tuple[str, ...],
    ) -> ExtractTableOutput:
        total_rows = sum(state.row_count for state in final_states)
        completed_count = sum(1 for state in final_states if state.status == "completed")
        return ExtractTableOutput(
            table=table_id,
            total_rows=total_rows,
            completed_chunks=completed_count,
            skipped_chunks=skipped_count,
            recovered_chunks=recovered,
        )
