"""SQLite state repository with WAL mode, single-writer lock, and crash recovery."""

from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, Self, cast

from oracle2parquet.domain.chunking import (
    BoundaryValue,
    ChunkKind,
    ChunkPlan,
    ChunkSpec,
    ChunkStatus,
)
from oracle2parquet.domain.errors import ConfigHashMismatchError
from oracle2parquet.domain.ports import (
    ChunkFileRecord,
    ChunkStateRecord,
    ChunkWriteResult,
    TableRunRecord,
)
from oracle2parquet.domain.schema import TableIdentifier
from oracle2parquet.infrastructure.fs import (
    remove_tree_if_exists,
    restrict_file_mode,
    unlink_if_exists,
)

DEFAULT_BUSY_TIMEOUT_MS = 30_000

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS table_runs (
    owner TEXT NOT NULL,
    table_name TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    initial_min TEXT,
    initial_max TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    PRIMARY KEY (owner, table_name)
);

CREATE TABLE IF NOT EXISTS chunks (
    owner TEXT NOT NULL,
    table_name TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    chunk_kind TEXT NOT NULL,
    range_start TEXT,
    range_end TEXT,
    is_final INTEGER NOT NULL,
    status TEXT NOT NULL,
    row_count INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (owner, table_name, chunk_id),
    FOREIGN KEY (owner, table_name)
        REFERENCES table_runs(owner, table_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS chunk_files (
    owner TEXT NOT NULL,
    table_name TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    file_name TEXT NOT NULL,
    byte_size INTEGER NOT NULL,
    row_count INTEGER NOT NULL,
    PRIMARY KEY (owner, table_name, chunk_id, file_name),
    FOREIGN KEY (owner, table_name, chunk_id)
        REFERENCES chunks(owner, table_name, chunk_id) ON DELETE CASCADE
);
"""


def _utc_now_iso() -> str:
    return datetime.now(tz=UTC).isoformat()


def _encode_boundary(value: BoundaryValue | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return f"dt:{value.isoformat()}"
    return f"int:{value}"


def _decode_boundary(raw: str | None) -> BoundaryValue | None:
    if raw is None:
        return None
    if raw.startswith("dt:"):
        return datetime.fromisoformat(raw[3:])
    if raw.startswith("int:"):
        return int(raw[4:])
    raise ValueError(f"unsupported persisted boundary encoding: {raw!r}")


def _cleanup_chunk_artifacts(table: TableIdentifier, chunk_id: str, output_dir: Path) -> None:
    table_dir = output_dir / table.qualified_name
    remove_tree_if_exists(table_dir / ".staging" / chunk_id)
    if not table_dir.exists():
        return
    prefix = f"{table.file_prefix}_{chunk_id}_part"
    for suffix in ("*.parquet", "*.parquet.tmp"):
        for candidate in table_dir.glob(f"{prefix}{suffix}"):
            unlink_if_exists(candidate)


def _row_to_table_run(row: sqlite3.Row) -> TableRunRecord:
    return TableRunRecord(
        table=TableIdentifier(owner=str(row["owner"]), table_name=str(row["table_name"])),
        config_hash=str(row["config_hash"]),
        status=str(row["status"]),
        initial_min=_decode_boundary(row["initial_min"]),
        initial_max=_decode_boundary(row["initial_max"]),
        started_at=str(row["started_at"]),
        finished_at=str(row["finished_at"]) if row["finished_at"] is not None else None,
    )


def _group_chunk_files(file_rows: list[sqlite3.Row]) -> dict[str, list[ChunkFileRecord]]:
    files_by_chunk: dict[str, list[ChunkFileRecord]] = {}
    for file_row in file_rows:
        chunk_id = str(file_row["chunk_id"])
        files_by_chunk.setdefault(chunk_id, []).append(
            ChunkFileRecord(
                file_name=str(file_row["file_name"]),
                byte_size=int(file_row["byte_size"]),
                row_count=int(file_row["row_count"]),
            )
        )
    return files_by_chunk


def _row_to_chunk_state(
    chunk_row: sqlite3.Row,
    files_by_chunk: dict[str, list[ChunkFileRecord]],
) -> ChunkStateRecord:
    chunk_id = str(chunk_row["chunk_id"])
    spec = ChunkSpec(
        chunk_id=chunk_id,
        kind=cast(ChunkKind, str(chunk_row["chunk_kind"])),
        start=_decode_boundary(chunk_row["range_start"]),
        end=_decode_boundary(chunk_row["range_end"]),
        is_final=bool(chunk_row["is_final"]),
    )
    return ChunkStateRecord(
        chunk=spec,
        status=cast(ChunkStatus, str(chunk_row["status"])),
        row_count=int(chunk_row["row_count"]),
        error_message=(
            str(chunk_row["error_message"]) if chunk_row["error_message"] is not None else None
        ),
        files=tuple(files_by_chunk.get(chunk_id, ())),
    )


class SqliteStateRepository:
    """StateRepositoryPort backed by local SQLite (WAL + single-writer mutex)."""

    def __init__(self, db_path: Path, busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS) -> None:
        self._db_path = db_path
        self._lock = threading.Lock()
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            str(db_path),
            timeout=busy_timeout_ms / 1000.0,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._initialize_database(busy_timeout_ms)

    def _initialize_database(self, busy_timeout_ms: int) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
            self._conn.executescript(_SCHEMA_SQL)
            self._conn.commit()
        restrict_file_mode(self._db_path)

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        with self._lock:
            self._conn.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def get_table_run(self, table: TableIdentifier) -> TableRunRecord | None:
        """Return persisted table run metadata, or None if not yet initialized."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT owner, table_name, config_hash, status,
                       initial_min, initial_max, started_at, finished_at
                FROM table_runs
                WHERE owner = ? AND table_name = ?
                """,
                (table.owner, table.table_name),
            ).fetchone()
        if row is None:
            return None
        return _row_to_table_run(row)

    def save_plan(self, plan: ChunkPlan) -> None:
        """Persist a new ChunkPlan or validate config_hash against an existing run."""
        now = _utc_now_iso()
        with self._lock:
            existing = self._conn.execute(
                "SELECT config_hash FROM table_runs WHERE owner = ? AND table_name = ?",
                (plan.table.owner, plan.table.table_name),
            ).fetchone()
            if existing is not None:
                self._validate_config_hash(plan, str(existing["config_hash"]))
                return
            self._insert_plan(plan, now)

    @staticmethod
    def _validate_config_hash(plan: ChunkPlan, persisted_hash: str) -> None:
        if persisted_hash != plan.config_hash:
            raise ConfigHashMismatchError(
                f"config hash mismatch for {plan.table.qualified_name}: "
                f"persisted={persisted_hash}, current={plan.config_hash}"
            )

    def _insert_plan(self, plan: ChunkPlan, now: str) -> None:
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO table_runs (
                    owner, table_name, config_hash, status,
                    initial_min, initial_max, started_at, finished_at
                ) VALUES (?, ?, ?, 'running', ?, ?, ?, NULL)
                """,
                (
                    plan.table.owner,
                    plan.table.table_name,
                    plan.config_hash,
                    _encode_boundary(plan.initial_min),
                    _encode_boundary(plan.initial_max),
                    now,
                ),
            )
            self._conn.executemany(
                """
                INSERT INTO chunks (
                    owner, table_name, chunk_id, chunk_kind,
                    range_start, range_end, is_final,
                    status, row_count, error_message, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', 0, NULL, ?)
                """,
                [
                    (
                        plan.table.owner,
                        plan.table.table_name,
                        chunk.chunk_id,
                        chunk.kind,
                        _encode_boundary(chunk.start),
                        _encode_boundary(chunk.end),
                        1 if chunk.is_final else 0,
                        now,
                    )
                    for chunk in plan.chunks
                ],
            )

    def list_chunks(self, table: TableIdentifier) -> tuple[ChunkStateRecord, ...]:
        """Return all persisted chunks and their current states for a table."""
        with self._lock:
            chunk_rows = self._conn.execute(
                """
                SELECT chunk_id, chunk_kind, range_start, range_end,
                       is_final, status, row_count, error_message
                FROM chunks
                WHERE owner = ? AND table_name = ?
                ORDER BY rowid ASC
                """,
                (table.owner, table.table_name),
            ).fetchall()
            file_rows = self._conn.execute(
                """
                SELECT chunk_id, file_name, byte_size, row_count
                FROM chunk_files
                WHERE owner = ? AND table_name = ?
                ORDER BY file_name ASC
                """,
                (table.owner, table.table_name),
            ).fetchall()

        files_by_chunk = _group_chunk_files(file_rows)
        return tuple(_row_to_chunk_state(chunk_row, files_by_chunk) for chunk_row in chunk_rows)

    def _delete_chunk_files(self, table: TableIdentifier, chunk_id: str) -> None:
        self._conn.execute(
            """
            DELETE FROM chunk_files
            WHERE owner = ? AND table_name = ? AND chunk_id = ?
            """,
            (table.owner, table.table_name, chunk_id),
        )

    def _update_chunk_status(
        self,
        table: TableIdentifier,
        chunk_id: str,
        status: Literal["pending", "running", "failed"],
        error_message: str | None = None,
    ) -> None:
        now = _utc_now_iso()
        with self._lock, self._conn:
            if status == "pending":
                self._delete_chunk_files(table, chunk_id)
                self._conn.execute(
                    """
                    UPDATE chunks
                    SET status = 'pending', row_count = 0, error_message = NULL, updated_at = ?
                    WHERE owner = ? AND table_name = ? AND chunk_id = ?
                    """,
                    (now, table.owner, table.table_name, chunk_id),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE chunks
                    SET status = ?, error_message = ?, updated_at = ?
                    WHERE owner = ? AND table_name = ? AND chunk_id = ?
                    """,
                    (status, error_message, now, table.owner, table.table_name, chunk_id),
                )

    def mark_chunk_running(self, table: TableIdentifier, chunk_id: str) -> None:
        """Transition a chunk to running status."""
        self._update_chunk_status(table, chunk_id, "running")

    def mark_chunk_completed(
        self, table: TableIdentifier, chunk_id: str, result: ChunkWriteResult
    ) -> None:
        """Persist finalized file metadata and mark a chunk completed."""
        now = _utc_now_iso()
        with self._lock, self._conn:
            self._delete_chunk_files(table, chunk_id)
            self._conn.executemany(
                """
                INSERT INTO chunk_files (
                    owner, table_name, chunk_id, file_name, byte_size, row_count
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        table.owner,
                        table.table_name,
                        chunk_id,
                        record.file_name,
                        record.byte_size,
                        record.row_count,
                    )
                    for record in result.files
                ],
            )
            self._conn.execute(
                """
                UPDATE chunks
                SET status = 'completed', row_count = ?, error_message = NULL, updated_at = ?
                WHERE owner = ? AND table_name = ? AND chunk_id = ?
                """,
                (result.row_count, now, table.owner, table.table_name, chunk_id),
            )

    def mark_chunk_failed(
        self, table: TableIdentifier, chunk_id: str, error_message: str
    ) -> None:
        """Record an error message and mark a chunk failed."""
        self._update_chunk_status(table, chunk_id, "failed", error_message=error_message)

    def mark_chunk_pending(self, table: TableIdentifier, chunk_id: str) -> None:
        """Reset an interrupted chunk back to pending status."""
        self._update_chunk_status(table, chunk_id, "pending")

    def mark_table_completed(self, table: TableIdentifier) -> None:
        """Mark the table run completed with a finish timestamp."""
        now = _utc_now_iso()
        with self._lock, self._conn:
            self._conn.execute(
                """
                UPDATE table_runs
                SET status = 'completed', finished_at = ?
                WHERE owner = ? AND table_name = ?
                """,
                (now, table.owner, table.table_name),
            )

    def recover_incomplete_chunks(
        self, table: TableIdentifier, output_dir: Path
    ) -> tuple[str, ...]:
        """Remove staging/unpromoted files for non-completed chunks and reset to pending."""
        now = _utc_now_iso()
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT chunk_id FROM chunks
                WHERE owner = ? AND table_name = ? AND status != 'completed'
                ORDER BY rowid ASC
                """,
                (table.owner, table.table_name),
            ).fetchall()
            chunk_ids = tuple(str(row["chunk_id"]) for row in rows)
            for chunk_id in chunk_ids:
                _cleanup_chunk_artifacts(table, chunk_id, output_dir)
            if chunk_ids:
                self._reset_chunks_in_db(table, chunk_ids, now)
        return chunk_ids

    def _reset_chunks_in_db(
        self, table: TableIdentifier, chunk_ids: tuple[str, ...], updated_at: str
    ) -> None:
        with self._conn:
            self._conn.executemany(
                """
                DELETE FROM chunk_files
                WHERE owner = ? AND table_name = ? AND chunk_id = ?
                """,
                [(table.owner, table.table_name, chunk_id) for chunk_id in chunk_ids],
            )
            self._conn.executemany(
                """
                UPDATE chunks
                SET status = 'pending', row_count = 0, error_message = NULL, updated_at = ?
                WHERE owner = ? AND table_name = ? AND chunk_id = ?
                """,
                [(updated_at, table.owner, table.table_name, chunk_id) for chunk_id in chunk_ids],
            )

    def reset_table(self, table: TableIdentifier, output_dir: Path) -> None:
        """Delete persisted state, output files, staging, and table manifest for one table."""
        with self._lock, self._conn:
            self._conn.execute(
                "DELETE FROM chunk_files WHERE owner = ? AND table_name = ?",
                (table.owner, table.table_name),
            )
            self._conn.execute(
                "DELETE FROM chunks WHERE owner = ? AND table_name = ?",
                (table.owner, table.table_name),
            )
            self._conn.execute(
                "DELETE FROM table_runs WHERE owner = ? AND table_name = ?",
                (table.owner, table.table_name),
            )
        remove_tree_if_exists(output_dir / table.qualified_name)
        manifests_dir = output_dir / "_manifests" / "tables"
        unlink_if_exists(manifests_dir / f"{table.file_prefix}.json")
        unlink_if_exists(manifests_dir / f"{table.file_prefix}.ready.jsonl")
