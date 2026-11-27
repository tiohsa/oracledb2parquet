"""Internal implementation of manifest publishing and tiered verification."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from oracle2parquet.contracts.manifest import (
    ManifestChunkEntry,
    ManifestFileEntry,
    ManifestVerification,
    TableManifest,
)
from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.errors import DomainError, RowCountMismatchError
from oracle2parquet.domain.ports import (
    ChunkFileRecord,
    ChunkReaderPort,
    ChunkStateRecord,
    MinMaxProviderPort,
    StateRepositoryPort,
    TableRunRecord,
)
from oracle2parquet.domain.schema import TableIdentifier


@dataclass(frozen=True, slots=True)
class VerifyAndPublishManifestInput:
    """Input DTO for VerifyAndPublishManifestUseCase."""

    table: TableConfig
    output_dir: Path
    verify_count: bool = False


@dataclass(frozen=True, slots=True)
class VerifyAndPublishManifestOutput:
    """Output DTO for VerifyAndPublishManifestUseCase."""

    manifest: TableManifest
    manifest_path: Path


def manifest_path_for(output_dir: Path, table: TableIdentifier) -> Path:
    """Return canonical table manifest path per SPEC.md section 5."""
    return output_dir / "_manifests" / "tables" / f"{table.file_prefix}.json"


def ready_list_path_for(output_dir: Path, table: TableIdentifier) -> Path:
    """Return canonical chunk completion notification JSONL path."""
    return output_dir / "_manifests" / "tables" / f"{table.file_prefix}.ready.jsonl"


def write_manifest_atomic(
    output_dir: Path,
    table: TableIdentifier,
    manifest: TableManifest,
) -> Path:
    """Atomically write TableManifest JSON to _manifests/tables/<owner>_<table>.json."""
    target = manifest_path_for(output_dir, table)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(".json.tmp")
    payload = manifest.to_json() + "\n"
    with tmp_path.open("w", encoding="utf-8") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp_path, target)
    return target


def append_ready_chunk_files(
    output_dir: Path,
    table: TableIdentifier,
    chunk_id: str,
    files: tuple[ChunkFileRecord, ...],
) -> Path:
    """Append finalized chunk file paths to <owner>_<table>.ready.jsonl."""
    target = ready_list_path_for(output_dir, table)
    target.parent.mkdir(parents=True, exist_ok=True)
    table_dir = output_dir / table.qualified_name
    with target.open("a", encoding="utf-8") as handle:
        for file_rec in files:
            entry = {
                "table": table.qualified_name,
                "chunk_id": chunk_id,
                "path": str(table_dir / file_rec.file_name),
                "byte_size": file_rec.byte_size,
                "row_count": file_rec.row_count,
            }
            handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    return target


def _build_manifest_entries(
    table: TableIdentifier,
    chunks: tuple[ChunkStateRecord, ...],
) -> tuple[int, tuple[ManifestChunkEntry, ...], tuple[ManifestFileEntry, ...]]:
    chunk_entries: list[ManifestChunkEntry] = []
    file_entries: list[ManifestFileEntry] = []
    total_rows = 0
    for chunk_state in chunks:
        if chunk_state.status != "completed":
            raise DomainError(
                f"cannot publish manifest for {table.qualified_name}: "
                f"chunk {chunk_state.chunk.chunk_id!r} has status {chunk_state.status!r}"
            )
        total_rows += chunk_state.row_count
        rel_paths: list[str] = []
        for file_rec in chunk_state.files:
            rel_path = f"{table.qualified_name}/{file_rec.file_name}"
            rel_paths.append(rel_path)
            file_entries.append(
                ManifestFileEntry(
                    path=rel_path,
                    byte_size=file_rec.byte_size,
                    row_count=file_rec.row_count,
                )
            )
        chunk_entries.append(
            ManifestChunkEntry(
                chunk_id=chunk_state.chunk.chunk_id,
                status=chunk_state.status,
                row_count=chunk_state.row_count,
                files=tuple(rel_paths),
            )
        )
    return total_rows, tuple(chunk_entries), tuple(file_entries)


class VerifyAndPublishManifestUseCase:
    """Run tiered post-extraction verification and publish atomic TableManifest JSON."""

    def __init__(
        self,
        state_repository: StateRepositoryPort,
        min_max_provider: MinMaxProviderPort | None = None,
        chunk_reader: ChunkReaderPort | None = None,
    ) -> None:
        self._state_repository = state_repository
        self._min_max_provider = min_max_provider
        self._chunk_reader = chunk_reader

    def _check_min_max(
        self,
        table_cfg: TableConfig,
        run: TableRunRecord,
    ) -> tuple[bool | None, str | None]:
        if table_cfg.mode != "chunked":
            return None, None
        if self._min_max_provider is None or table_cfg.split_key is None:
            raise DomainError(
                f"min_max_provider is required for chunked table {table_cfg.full_name}"
            )
        post_min, post_max = self._min_max_provider.get_min_max(
            table_cfg.identifier,
            table_cfg.split_key,
            range_start=table_cfg.range_start,
            range_end=table_cfg.range_end,
        )
        matched = run.initial_min == post_min and run.initial_max == post_max
        if matched:
            return True, None
        error = (
            f"MIN/MAX mismatch for {table_cfg.full_name}: "
            f"initial=({run.initial_min!r}, {run.initial_max!r}), "
            f"final=({post_min!r}, {post_max!r})"
        )
        return False, error

    def _check_count(
        self,
        table_cfg: TableConfig,
        total_rows: int,
        verify_count: bool,
    ) -> tuple[bool, int | None, str | None]:
        should_verify = verify_count or table_cfg.verify_count
        if not should_verify:
            return False, None, None
        if self._chunk_reader is None:
            raise DomainError(
                f"chunk_reader is required for COUNT(*) verification of {table_cfg.full_name}"
            )
        db_count = self._chunk_reader.count_rows(
            table_cfg.identifier,
            split_key=table_cfg.split_key,
            range_start=table_cfg.range_start,
            range_end=table_cfg.range_end,
            include_null_chunk=table_cfg.include_null_chunk,
        )
        if db_count == total_rows:
            return True, db_count, None
        error = (
            f"COUNT(*) mismatch for {table_cfg.full_name}: "
            f"db_count={db_count}, extracted_rows={total_rows}"
        )
        return True, db_count, error

    def execute(
        self, request: VerifyAndPublishManifestInput
    ) -> VerifyAndPublishManifestOutput:
        """Verify chunked MIN/MAX and optional COUNT(*), then atomically publish manifest."""
        table_id = request.table.identifier
        run = self._state_repository.get_table_run(table_id)
        if run is None:
            raise DomainError(f"no persisted state found for table {table_id.qualified_name}")

        chunks = self._state_repository.list_chunks(table_id)
        total_rows, chunk_entries, file_entries = _build_manifest_entries(table_id, chunks)

        min_max_matched, min_max_error = self._check_min_max(request.table, run)
        count_executed, db_count, count_error = self._check_count(
            request.table, total_rows, request.verify_count
        )

        failed = min_max_error is not None or count_error is not None
        finished_at = run.finished_at or datetime.now(tz=UTC).isoformat()
        manifest = TableManifest(
            table_name=table_id.qualified_name,
            config_hash=run.config_hash,
            status="failed" if failed else "completed",
            total_rows=total_rows,
            chunks=chunk_entries,
            files=file_entries,
            verification=ManifestVerification(
                footer_matched=True,
                min_max_matched=min_max_matched,
                verify_count_executed=count_executed,
                db_count=db_count,
            ),
            started_at=run.started_at,
            finished_at=finished_at,
        )
        manifest_path = write_manifest_atomic(request.output_dir, table_id, manifest)

        if min_max_error is not None:
            raise RowCountMismatchError(min_max_error)
        if count_error is not None:
            raise RowCountMismatchError(count_error)

        if run.status != "completed":
            self._state_repository.mark_table_completed(table_id)
        return VerifyAndPublishManifestOutput(manifest=manifest, manifest_path=manifest_path)
