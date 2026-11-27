"""Behavior tests for manifest publishing, ready list, and tiered verification."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from oracle2parquet.adapters.outbound.in_memory_extraction import InMemoryChunkReader
from oracle2parquet.adapters.outbound.in_memory_planning import InMemoryMinMaxProvider
from oracle2parquet.adapters.outbound.sqlite_state_repository import SqliteStateRepository
from oracle2parquet.application.manifest import (
    VerifyAndPublishManifestInput,
    VerifyAndPublishManifestUseCase,
    append_ready_chunk_files,
    manifest_path_for,
)
from oracle2parquet.domain.chunking import build_chunk_plan
from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.errors import DomainError, RowCountMismatchError
from oracle2parquet.domain.ports import ChunkFileRecord, ChunkWriteResult
from oracle2parquet.domain.schema import TableIdentifier


def test_publishes_manifest_from_sqlite_after_local_files_evacuated(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    cfg = TableConfig(
        owner="APP",
        table_name="ORDERS",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=100,
    )
    plan = build_chunk_plan(cfg, min_val=0, max_val=100, max_chunks=10)
    file_rec = ChunkFileRecord("APP_ORDERS_c000001_part000001.parquet", 4096, 100)
    min_max = InMemoryMinMaxProvider({(plan.table, "ID"): (0, 100)})

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "c000001", ChunkWriteResult(100, (file_rec,)))
        result = VerifyAndPublishManifestUseCase(repo, min_max_provider=min_max).execute(
            VerifyAndPublishManifestInput(table=cfg, output_dir=output_dir)
        )

    decoded = json.loads(result.manifest_path.read_text(encoding="utf-8"))
    assert result.manifest_path == manifest_path_for(output_dir, plan.table)
    assert decoded["status"] == "completed"
    assert decoded["total_rows"] == 100
    assert decoded["files"][0]["byte_size"] == 4096
    assert decoded["verification"]["min_max_matched"] is True


def test_min_max_none_equals_none_passes_for_empty_chunked_table(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    cfg = TableConfig(
        owner="APP",
        table_name="EMPTY_T",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=100,
    )
    plan = build_chunk_plan(cfg, min_val=None, max_val=None, max_chunks=10)
    min_max = InMemoryMinMaxProvider({(plan.table, "ID"): (None, None)})

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        result = VerifyAndPublishManifestUseCase(repo, min_max_provider=min_max).execute(
            VerifyAndPublishManifestInput(table=cfg, output_dir=output_dir)
        )

    assert result.manifest.status == "completed"
    assert result.manifest.total_rows == 0
    assert result.manifest.verification.min_max_matched is True


def test_min_max_mismatch_records_failure_in_manifest_and_raises(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    cfg = TableConfig(
        owner="APP",
        table_name="DRIFT",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=100,
    )
    plan = build_chunk_plan(cfg, min_val=0, max_val=100, max_chunks=10)
    min_max = InMemoryMinMaxProvider({(plan.table, "ID"): (0, 200)})

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "c000001", ChunkWriteResult(100, ()))
        use_case = VerifyAndPublishManifestUseCase(repo, min_max_provider=min_max)
        with pytest.raises(RowCountMismatchError, match="MIN/MAX mismatch"):
            use_case.execute(VerifyAndPublishManifestInput(table=cfg, output_dir=output_dir))

    decoded = json.loads(manifest_path_for(output_dir, plan.table).read_text(encoding="utf-8"))
    assert decoded["status"] == "failed"
    assert decoded["verification"]["min_max_matched"] is False


def test_verify_count_checks_exact_db_count_and_raises_on_mismatch(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    cfg = TableConfig(owner="APP", table_name="SMALL", mode="full")
    plan = build_chunk_plan(cfg, min_val=None, max_val=None, max_chunks=10)
    reader = InMemoryChunkReader(table_row_counts={plan.table: 42})

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "full", ChunkWriteResult(40, ()))
        use_case = VerifyAndPublishManifestUseCase(repo, chunk_reader=reader)
        with pytest.raises(RowCountMismatchError, match="db_count=42, extracted_rows=40"):
            use_case.execute(
                VerifyAndPublishManifestInput(table=cfg, output_dir=output_dir, verify_count=True)
            )

    decoded = json.loads(manifest_path_for(output_dir, plan.table).read_text(encoding="utf-8"))
    assert decoded["verification"]["verify_count_executed"] is True
    assert decoded["verification"]["db_count"] == 42


def test_append_ready_chunk_files_writes_jsonl_entries(tmp_path: Path) -> None:
    table = TableIdentifier("APP", "ORDERS")
    files = (
        ChunkFileRecord("APP_ORDERS_c000001_part000001.parquet", 1024, 50),
        ChunkFileRecord("APP_ORDERS_c000001_part000002.parquet", 512, 25),
    )

    ready_path = append_ready_chunk_files(tmp_path, table, "c000001", files)
    lines = [json.loads(line) for line in ready_path.read_text(encoding="utf-8").splitlines()]

    assert len(lines) == 2
    assert lines[0]["chunk_id"] == "c000001"
    assert lines[0]["path"].endswith("APP.ORDERS/APP_ORDERS_c000001_part000001.parquet")
    assert lines[1]["row_count"] == 25


def test_manifest_forwards_range_and_count_params_for_ranged_table(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    cfg = TableConfig(
        owner="APP",
        table_name="ORDERS",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=100,
        range_start=10,
        range_end=50,
        include_null_chunk=True,
    )
    plan = build_chunk_plan(cfg, min_val=10, max_val=50, max_chunks=10)
    min_max = InMemoryMinMaxProvider({(plan.table, "ID"): (10, 50)})
    reader = InMemoryChunkReader(table_row_counts={plan.table: 25})

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "c000001", ChunkWriteResult(20, ()))
        repo.mark_chunk_completed(plan.table, "null", ChunkWriteResult(5, ()))
        result = VerifyAndPublishManifestUseCase(
            repo, min_max_provider=min_max, chunk_reader=reader
        ).execute(
            VerifyAndPublishManifestInput(table=cfg, output_dir=output_dir, verify_count=True)
        )

    assert min_max.calls == [(plan.table, "ID", 10, 50)]
    assert reader.count_calls == [(plan.table, "ID", 10, 50, True)]
    assert result.manifest.status == "completed"
    assert result.manifest.verification.min_max_matched is True
    assert result.manifest.verification.db_count == 25


def test_raises_when_table_run_is_missing(tmp_path: Path) -> None:
    cfg = TableConfig(owner="APP", table_name="MISSING", mode="full")
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        use_case = VerifyAndPublishManifestUseCase(repo)
        with pytest.raises(
            DomainError, match=r"no persisted state found for table APP\.MISSING"
        ):
            use_case.execute(VerifyAndPublishManifestInput(table=cfg, output_dir=tmp_path))


def test_raises_when_any_chunk_is_not_completed(tmp_path: Path) -> None:
    cfg = TableConfig(
        owner="APP",
        table_name="PARTIAL",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=10,
    )
    plan = build_chunk_plan(cfg, min_val=0, max_val=20, max_chunks=10)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "c000001", ChunkWriteResult(10, ()))
        use_case = VerifyAndPublishManifestUseCase(
            repo, min_max_provider=InMemoryMinMaxProvider({(plan.table, "ID"): (0, 20)})
        )
        with pytest.raises(DomainError, match="chunk 'c000002' has status 'pending'"):
            use_case.execute(VerifyAndPublishManifestInput(table=cfg, output_dir=tmp_path))


def test_raises_when_min_max_provider_missing_for_chunked_table(tmp_path: Path) -> None:
    cfg = TableConfig(
        owner="APP",
        table_name="ORDERS",
        mode="chunked",
        split_key="ID",
        split_key_type="int",
        chunk_width=100,
    )
    plan = build_chunk_plan(cfg, min_val=0, max_val=50, max_chunks=10)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "c000001", ChunkWriteResult(50, ()))
        use_case = VerifyAndPublishManifestUseCase(repo, min_max_provider=None)
        with pytest.raises(DomainError, match="min_max_provider is required"):
            use_case.execute(VerifyAndPublishManifestInput(table=cfg, output_dir=tmp_path))


def test_raises_when_chunk_reader_missing_for_verify_count(tmp_path: Path) -> None:
    cfg = TableConfig(owner="APP", table_name="SMALL", mode="full")
    plan = build_chunk_plan(cfg, min_val=None, max_val=None, max_chunks=10)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "full", ChunkWriteResult(10, ()))
        use_case = VerifyAndPublishManifestUseCase(repo, chunk_reader=None)
        with pytest.raises(DomainError, match=r"chunk_reader is required for COUNT\(\*\)"):
            use_case.execute(
                VerifyAndPublishManifestInput(table=cfg, output_dir=tmp_path, verify_count=True)
            )


def test_table_config_verify_count_overrides_false_input(tmp_path: Path) -> None:
    cfg = TableConfig(owner="APP", table_name="SMALL", mode="full", verify_count=True)
    plan = build_chunk_plan(cfg, min_val=None, max_val=None, max_chunks=10)
    reader = InMemoryChunkReader(table_row_counts={plan.table: 15})
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "full", ChunkWriteResult(15, ()))
        result = VerifyAndPublishManifestUseCase(repo, chunk_reader=reader).execute(
            VerifyAndPublishManifestInput(table=cfg, output_dir=tmp_path, verify_count=False)
        )

    assert result.manifest.verification.verify_count_executed is True
    assert result.manifest.verification.db_count == 15
    assert len(reader.count_calls) == 1


def test_marks_running_table_completed_on_success(tmp_path: Path) -> None:
    cfg = TableConfig(owner="APP", table_name="SMALL", mode="full")
    plan = build_chunk_plan(cfg, min_val=None, max_val=None, max_chunks=10)
    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "full", ChunkWriteResult(10, ()))
        initial_run = repo.get_table_run(plan.table)
        assert initial_run is not None
        assert initial_run.status == "running"
        VerifyAndPublishManifestUseCase(repo).execute(
            VerifyAndPublishManifestInput(table=cfg, output_dir=tmp_path)
        )
        run = repo.get_table_run(plan.table)

    assert run is not None
    assert run.status == "completed"
