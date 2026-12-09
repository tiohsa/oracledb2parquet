"""Behavior tests for PyArrowParquetWriter and SQLite/Parquet integration."""

from __future__ import annotations

import json
import math
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from oracle2parquet.adapters.outbound.disk_space_monitor import PosixDiskSpaceMonitor
from oracle2parquet.adapters.outbound.parquet_writer import PyArrowParquetWriter
from oracle2parquet.adapters.outbound.sqlite_state_repository import SqliteStateRepository
from oracle2parquet.application.manifest import (
    VerifyAndPublishManifestInput,
    VerifyAndPublishManifestUseCase,
)
from oracle2parquet.domain.chunking import ChunkSpec, build_chunk_plan
from oracle2parquet.domain.config import TableConfig
from oracle2parquet.domain.errors import DiskSpaceExhaustedError, RowCountMismatchError
from oracle2parquet.domain.ports import ChunkWriteRequest
from oracle2parquet.domain.schema import ArrowColumnType, TableIdentifier

SAMPLE_SCHEMA: tuple[tuple[str, ArrowColumnType], ...] = (
    ("ID", ArrowColumnType(kind="int64")),
    ("AMOUNT", ArrowColumnType(kind="decimal128", precision=12, scale=2)),
    ("CREATED_AT", ArrowColumnType(kind="timestamp_us")),
    ("STATUS", ArrowColumnType(kind="string")),
)


def _sample_request(
    output_dir: Path,
    chunk_id: str = "c000001",
    max_part_rows: int = 100,
    max_part_bytes: int = 10_000_000,
) -> ChunkWriteRequest:
    return ChunkWriteRequest(
        table=TableIdentifier("APP", "ORDERS"),
        chunk=ChunkSpec(chunk_id=chunk_id, kind="range", start=0, end=100, is_final=True),
        schema=SAMPLE_SCHEMA,
        output_dir=output_dir,
        max_part_rows=max_part_rows,
        max_part_bytes=max_part_bytes,
    )


def test_writes_zstd_parquet_with_exact_types_and_cleans_staging(tmp_path: Path) -> None:
    request = _sample_request(tmp_path)
    ts = datetime(2025, 3, 15, 10, 20, 30, 123456)
    rows: list[list[object]] = [
        [1, Decimal("1234.56"), ts, "OPEN"],
        [2, None, None, None],
    ]
    writer = PyArrowParquetWriter()

    result = writer.write_chunk(request, iter([rows]))
    writer.release_memory()

    out_file = tmp_path / "APP.ORDERS" / "APP_ORDERS_c000001_part000001.parquet"
    meta = pq.read_metadata(out_file)
    table = pq.read_table(out_file)

    assert (result.row_count, len(result.files)) == (2, 1)
    assert meta.row_group(0).column(0).compression == "ZSTD"
    assert table.to_pydict() == {
        "ID": [1, 2],
        "AMOUNT": [Decimal("1234.56"), None],
        "CREATED_AT": [ts, None],
        "STATUS": ["OPEN", None],
    }
    assert not (tmp_path / "APP.ORDERS" / ".staging" / "c000001").exists()


def test_rotates_part_files_by_row_limit(tmp_path: Path) -> None:
    request = _sample_request(tmp_path, max_part_rows=2)
    ts = datetime(2025, 1, 1, 0, 0, 0)
    batch = [[idx, Decimal("1.00"), ts, f"row-{idx}"] for idx in range(5)]

    result = PyArrowParquetWriter().write_chunk(request, iter([batch]))

    assert result.row_count == 5
    assert [f.file_name for f in result.files] == [
        "APP_ORDERS_c000001_part000001.parquet",
        "APP_ORDERS_c000001_part000002.parquet",
        "APP_ORDERS_c000001_part000003.parquet",
    ]
    assert [f.row_count for f in result.files] == [2, 2, 1]


def test_rotates_part_files_by_compressed_byte_limit(tmp_path: Path) -> None:
    request = _sample_request(tmp_path, max_part_rows=1000, max_part_bytes=1)
    ts = datetime(2025, 1, 1, 0, 0, 0)
    b1 = [[1, Decimal("1.00"), ts, "alpha"]]
    b2 = [[2, Decimal("2.00"), ts, "beta"]]

    result = PyArrowParquetWriter().write_chunk(request, iter([b1, b2]))

    assert result.row_count == 2
    assert len(result.files) == 2


def test_zero_row_chunk_produces_no_parquet_files(tmp_path: Path) -> None:
    request = _sample_request(tmp_path)

    result = PyArrowParquetWriter().write_chunk(request, iter([[], []]))

    assert result.row_count == 0
    assert result.files == ()
    assert not (tmp_path / "APP.ORDERS").exists()


def test_raises_row_count_mismatch_without_promoting_files(tmp_path: Path) -> None:
    request = _sample_request(tmp_path)
    ts = datetime(2025, 1, 1, 0, 0, 0)
    rows = [[1, Decimal("1.00"), ts, "ok"], [2, Decimal("2.00"), ts, "ok"]]
    writer = PyArrowParquetWriter(footer_row_reader=lambda _p: 1)

    with pytest.raises(RowCountMismatchError, match="fetched=2, parquet_footer=1"):
        writer.write_chunk(request, iter([rows]))

    table_dir = tmp_path / "APP.ORDERS"
    assert list(table_dir.glob("*.parquet")) == []


def test_aborts_write_when_disk_space_guard_triggers(tmp_path: Path) -> None:
    request = _sample_request(tmp_path)
    ts = datetime(2025, 1, 1, 0, 0, 0)
    monitor = PosixDiskSpaceMonitor(free_bytes_provider=lambda _p: 100)
    writer = PyArrowParquetWriter(disk_monitor=monitor, required_free_bytes=1024)

    with pytest.raises(DiskSpaceExhaustedError, match="insufficient free disk space"):
        writer.write_chunk(request, iter([[[1, Decimal("1.00"), ts, "ok"]]]))

    table_dir = tmp_path / "APP.ORDERS"
    assert not table_dir.exists() or list(table_dir.glob("*.parquet")) == []


def test_evacuation_resume_and_manifest_serialization_integration(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    cfg = TableConfig(owner="APP", table_name="ORDERS", mode="full")
    plan = build_chunk_plan(cfg, min_val=None, max_val=None, max_chunks=10)
    req = ChunkWriteRequest(
        table=plan.table,
        chunk=plan.chunks[0],
        schema=SAMPLE_SCHEMA,
        output_dir=output_dir,
        max_part_rows=10,
        max_part_bytes=1_000_000,
    )
    ts = datetime(2025, 5, 1, 0, 0, 0)
    write_result = PyArrowParquetWriter().write_chunk(req, iter([[[1, Decimal("9.99"), ts, "A"]]]))

    with SqliteStateRepository(tmp_path / "state.db") as repo:
        repo.save_plan(plan)
        repo.mark_chunk_completed(plan.table, "full", write_result)
        (output_dir / "APP.ORDERS" / write_result.files[0].file_name).unlink()
        manifest_out = VerifyAndPublishManifestUseCase(state_repository=repo).execute(
            VerifyAndPublishManifestInput(table=cfg, output_dir=output_dir, verify_count=False)
        )
        persisted = repo.list_chunks(plan.table)

    decoded = json.loads(manifest_out.manifest_path.read_text(encoding="utf-8"))
    assert persisted[0].status == "completed"
    assert persisted[0].files == write_result.files
    assert decoded["status"] == "completed"
    assert decoded["total_rows"] == 1
    assert decoded["verification"]["footer_matched"] is True


def test_writes_parquet_format_version_2_6_and_aggregates_batches(tmp_path: Path) -> None:
    request = _sample_request(tmp_path, max_part_rows=10)
    ts = datetime(2025, 1, 1, 0, 0, 0)
    b1 = [[1, Decimal("1.00"), ts, "a"]]
    b2 = [[2, Decimal("2.00"), ts, "b"]]

    result = PyArrowParquetWriter().write_chunk(request, iter([b1, b2]))
    out_file = tmp_path / "APP.ORDERS" / result.files[0].file_name
    meta = pq.read_metadata(out_file)

    assert len(result.files) == 1
    assert result.row_count == 2
    assert meta.format_version == "2.6"


def test_exact_max_part_rows_boundary_produces_single_part(tmp_path: Path) -> None:
    request = _sample_request(tmp_path, max_part_rows=2)
    ts = datetime(2025, 1, 1, 0, 0, 0)
    rows = [[1, Decimal("1.00"), ts, "a"], [2, Decimal("2.00"), ts, "b"]]

    result = PyArrowParquetWriter().write_chunk(request, iter([rows]))

    assert len(result.files) == 1
    assert result.files[0].row_count == 2


def test_writes_decimal128_38_0_and_boundary_timestamps(tmp_path: Path) -> None:
    schema = (
        ("BIG_NUM", ArrowColumnType(kind="decimal128", precision=38, scale=0)),
        ("TS", ArrowColumnType(kind="timestamp_us")),
    )
    req = ChunkWriteRequest(
        table=TableIdentifier("APP", "BOUNDS"),
        chunk=ChunkSpec("full", "full", None, None, True),
        schema=schema,
        output_dir=tmp_path,
        max_part_rows=10,
        max_part_bytes=10_000_000,
    )
    max_dec = Decimal("1" + "0" * 37)
    rows = [[max_dec, datetime(1, 1, 1, 0, 0, 0)], [-max_dec, datetime(9999, 12, 31, 23, 59, 59)]]

    result = PyArrowParquetWriter().write_chunk(req, iter([rows]))
    table = pq.read_table(tmp_path / "APP.BOUNDS" / result.files[0].file_name)

    assert table.to_pydict()["BIG_NUM"] == [max_dec, -max_dec]
    assert table.to_pydict()["TS"] == [
        datetime(1, 1, 1, 0, 0, 0),
        datetime(9999, 12, 31, 23, 59, 59),
    ]


def test_empty_batch_iterator_produces_no_files(tmp_path: Path) -> None:
    request = _sample_request(tmp_path)
    result = PyArrowParquetWriter().write_chunk(request, iter([]))

    assert result.row_count == 0
    assert result.files == ()
    assert not (tmp_path / "APP.ORDERS").exists()


def test_aborts_open_writer_when_disk_guard_triggers_mid_write(tmp_path: Path) -> None:
    request = _sample_request(tmp_path, max_part_rows=100)
    ts = datetime(2025, 1, 1, 0, 0, 0)
    calls = {"n": 0}

    def _free_bytes(_path: Path) -> int:
        calls["n"] += 1
        return 10_000 if calls["n"] == 1 else 100

    monitor = PosixDiskSpaceMonitor(free_bytes_provider=_free_bytes)
    writer = PyArrowParquetWriter(disk_monitor=monitor, required_free_bytes=1024)
    batches = iter([[[1, Decimal("1.00"), ts, "a"]], [[2, Decimal("2.00"), ts, "b"]]])

    with pytest.raises(DiskSpaceExhaustedError, match="insufficient free disk space"):
        writer.write_chunk(request, batches)

    table_dir = tmp_path / "APP.ORDERS"
    assert list(table_dir.glob("*.parquet")) == []
    assert list(table_dir.glob("*.parquet.tmp")) == []


def test_writes_float64_including_null_and_special_ieee754_values(tmp_path: Path) -> None:
    schema = (("VAL", ArrowColumnType(kind="float64")),)
    req = ChunkWriteRequest(
        table=TableIdentifier("APP", "FLOATS"),
        chunk=ChunkSpec("full", "full", None, None, True),
        schema=schema,
        output_dir=tmp_path,
        max_part_rows=10,
        max_part_bytes=10_000_000,
    )
    rows: list[list[object]] = [
        [1.5],
        [-0.25],
        [None],
        [float("nan")],
        [float("inf")],
        [float("-inf")],
    ]

    result = PyArrowParquetWriter().write_chunk(req, iter([rows]))
    table = pq.read_table(tmp_path / "APP.FLOATS" / result.files[0].file_name)
    values = table.to_pydict()["VAL"]

    assert table.schema.field("VAL").type == pa.float64()
    assert values[:3] == [1.5, -0.25, None]
    assert math.isnan(values[3])
    assert values[4:] == [float("inf"), float("-inf")]
