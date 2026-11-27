"""Behavior tests for SqliteStateRepository persistence, resume, and crash recovery."""

from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from oracle2parquet.adapters.outbound.sqlite_state_repository import SqliteStateRepository
from oracle2parquet.domain.chunking import ChunkPlan, build_chunk_plan
from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.errors import ConfigHashMismatchError
from oracle2parquet.domain.ports import ChunkFileRecord, ChunkWriteResult
from oracle2parquet.domain.schema import TableIdentifier


def _make_int_plan(table_name: str = "ORDERS", chunk_width: int = 100) -> ChunkPlan:
    cfg = TableConfig(
        owner="APP",
        table_name=table_name,
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=chunk_width,
        include_null_chunk=True,
    )
    return build_chunk_plan(cfg, min_val=0, max_val=200, max_chunks=10)


def test_initializes_wal_mode_and_private_permissions(tmp_path: Path) -> None:
    db_path = tmp_path / "state" / "state.db"
    with SqliteStateRepository(db_path):
        pass

    conn = sqlite3.connect(str(db_path))
    try:
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    finally:
        conn.close()

    assert str(mode).lower() == "wal"
    assert (db_path.stat().st_mode & 0o777) == 0o600


def test_persists_plan_and_reuses_completed_chunks_on_resume(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    plan = _make_int_plan()
    result = ChunkWriteResult(
        row_count=100,
        files=(ChunkFileRecord("APP_ORDERS_c000001_part000001.parquet", 2048, 100),),
    )
    with SqliteStateRepository(db_path) as repo:
        repo.save_plan(plan)
        repo.mark_chunk_running(plan.table, "c000001")
        repo.mark_chunk_completed(plan.table, "c000001", result)
        repo.save_plan(plan)
        chunks = {c.chunk.chunk_id: c for c in repo.list_chunks(plan.table)}
        run = repo.get_table_run(plan.table)

    assert run is not None
    assert (run.initial_min, run.initial_max) == (0, 200)
    assert chunks["c000001"].status == "completed"
    assert chunks["c000001"].files == result.files
    assert (chunks["c000002"].status, chunks["null"].status) == ("pending", "pending")


def test_persists_datetime_boundaries_round_trip(tmp_path: Path) -> None:
    cfg = TableConfig(
        owner="APP",
        table_name="EVENTS",
        mode="chunked",
        split_key="CREATED_AT",
        split_key_type="datetime",
        chunk_width=timedelta(days=1),
    )
    start_dt = datetime(2025, 1, 1, 0, 0, 0)
    end_dt = datetime(2025, 1, 2, 12, 30, 0)
    plan = build_chunk_plan(cfg, min_val=start_dt, max_val=end_dt, max_chunks=10)

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        run = repo.get_table_run(plan.table)
        chunks = repo.list_chunks(plan.table)

    assert run is not None
    assert (run.initial_min, run.initial_max) == (start_dt, end_dt)
    assert chunks[0].chunk.start == start_dt
    assert chunks[-1].chunk.end == end_dt


def test_rejects_resume_when_config_hash_changes(tmp_path: Path) -> None:
    plan_v1 = _make_int_plan(chunk_width=100)
    plan_v2 = _make_int_plan(chunk_width=50)

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan_v1)
        with pytest.raises(ConfigHashMismatchError, match="config hash mismatch"):
            repo.save_plan(plan_v2)


def test_recover_deletes_staging_and_unpromoted_parent_files_only(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    plan = _make_int_plan()
    table_dir = output_dir / plan.table.qualified_name
    (table_dir / ".staging" / "c000002").mkdir(parents=True)
    staged_tmp = table_dir / ".staging" / "c000002" / "APP_ORDERS_c000002_part000001.parquet.tmp"
    partial_parent = table_dir / "APP_ORDERS_c000002_part000001.parquet"
    completed_parent = table_dir / "APP_ORDERS_c000001_part000001.parquet"
    staged_tmp.write_bytes(b"tmp")
    partial_parent.write_bytes(b"partial")
    completed_parent.write_bytes(b"good")

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(
            plan.table,
            "c000001",
            ChunkWriteResult(10, (ChunkFileRecord(completed_parent.name, 4, 10),)),
        )
        repo.mark_chunk_running(plan.table, "c000002")
        repo.mark_chunk_failed(plan.table, "null", "transient network error")
        recovered = repo.recover_incomplete_chunks(plan.table, output_dir)
        statuses = {c.chunk.chunk_id: c.status for c in repo.list_chunks(plan.table)}

    assert recovered == ("c000002", "null")
    assert not staged_tmp.exists()
    assert not partial_parent.exists()
    assert completed_parent.exists()
    assert statuses == {"c000001": "completed", "c000002": "pending", "null": "pending"}


def test_reset_table_isolates_target_from_other_tables(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    plan_t1 = _make_int_plan("ORDERS")
    plan_t2 = _make_int_plan("ITEMS")
    t1_file = output_dir / "APP.ORDERS" / "APP_ORDERS_c000001_part000001.parquet"
    t2_file = output_dir / "APP.ITEMS" / "APP_ITEMS_c000001_part000001.parquet"
    t1_manifest = output_dir / "_manifests" / "tables" / "APP_ORDERS.json"
    t2_manifest = output_dir / "_manifests" / "tables" / "APP_ITEMS.json"
    for path in (t1_file, t2_file, t1_manifest, t2_manifest):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("data", encoding="utf-8")

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan_t1)
        repo.save_plan(plan_t2)
        repo.reset_table(TableIdentifier("APP", "ORDERS"), output_dir)
        t1_run = repo.get_table_run(plan_t1.table)
        t2_run = repo.get_table_run(plan_t2.table)

    assert t1_run is None
    assert t2_run is not None
    assert not (output_dir / "APP.ORDERS").exists()
    assert not t1_manifest.exists()
    assert (t2_file.exists(), t2_manifest.exists()) == (True, True)


def test_single_writer_lock_handles_concurrent_chunk_updates(tmp_path: Path) -> None:
    cfg = TableConfig(
        owner="APP",
        table_name="CONCURRENT",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=10,
    )
    plan = build_chunk_plan(cfg, min_val=0, max_val=80, max_chunks=20)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)

        def _complete(chunk_id: str) -> None:
            repo.mark_chunk_running(plan.table, chunk_id)
            repo.mark_chunk_completed(
                plan.table,
                chunk_id,
                ChunkWriteResult(10, (ChunkFileRecord(f"{chunk_id}.parquet", 128, 10),)),
            )

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(_complete, [c.chunk_id for c in plan.chunks]))
        repo.mark_table_completed(plan.table)
        chunks = repo.list_chunks(plan.table)
        run = repo.get_table_run(plan.table)

    assert all(c.status == "completed" for c in chunks)
    assert run is not None
    assert run.status == "completed"
    assert run.finished_at is not None


def test_mark_chunk_failed_and_pending_updates_status_and_clears_files(tmp_path: Path) -> None:
    plan = _make_int_plan()
    result = ChunkWriteResult(10, (ChunkFileRecord("p1.parquet", 128, 10),))
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_failed(plan.table, "c000001", "ORA-03113: eof")
        failed = {c.chunk.chunk_id: c for c in repo.list_chunks(plan.table)}["c000001"]
        repo.mark_chunk_completed(plan.table, "c000002", result)
        repo.mark_chunk_pending(plan.table, "c000002")
        reset = {c.chunk.chunk_id: c for c in repo.list_chunks(plan.table)}["c000002"]

    assert (failed.status, failed.error_message) == ("failed", "ORA-03113: eof")
    assert (reset.status, reset.row_count, reset.error_message, reset.files) == (
        "pending",
        0,
        None,
        (),
    )


def test_mark_chunk_completed_accepts_zero_row_chunk(tmp_path: Path) -> None:
    plan = _make_int_plan()
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "c000001", ChunkWriteResult(0, ()))
        chunk = {c.chunk.chunk_id: c for c in repo.list_chunks(plan.table)}["c000001"]

    assert chunk.status == "completed"
    assert chunk.row_count == 0
    assert chunk.files == ()


def test_save_plan_persists_full_mode_and_negative_zero_boundaries(tmp_path: Path) -> None:
    full_cfg = TableConfig(owner="APP", table_name="FULL_TBL", mode="full")
    full_plan = build_chunk_plan(full_cfg, min_val=None, max_val=None, max_chunks=10)
    int_cfg = TableConfig(
        owner="APP",
        table_name="NEG_TBL",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=50,
    )
    int_plan = build_chunk_plan(int_cfg, min_val=-100, max_val=0, max_chunks=10)

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(full_plan)
        repo.save_plan(int_plan)
        full_run = repo.get_table_run(full_plan.table)
        int_run = repo.get_table_run(int_plan.table)
        int_chunks = repo.list_chunks(int_plan.table)

    assert full_run is not None
    assert (full_run.initial_min, full_run.initial_max) == (None, None)
    assert int_run is not None
    assert (int_run.initial_min, int_run.initial_max) == (-100, 0)
    assert (int_chunks[0].chunk.start, int_chunks[-1].chunk.end) == (-100, 0)


def test_reset_table_removes_ready_jsonl_and_is_idempotent(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    plan = _make_int_plan("ORDERS")
    ready_file = output_dir / "_manifests" / "tables" / "APP_ORDERS.ready.jsonl"
    ready_file.parent.mkdir(parents=True, exist_ok=True)
    ready_file.write_text('{"chunk_id":"c000001"}\n', encoding="utf-8")

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.reset_table(plan.table, output_dir)
        repo.reset_table(plan.table, output_dir)
        run = repo.get_table_run(plan.table)

    assert run is None
    assert not ready_file.exists()
