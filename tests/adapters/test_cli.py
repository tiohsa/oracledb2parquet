"""Unit and E2E behavior tests for CLI inbound adapter (SPEC.md section 10 AC 1-7)."""

from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from oracle2parquet.adapters.inbound.cli import (
    EXIT_DISK_FULL,
    EXIT_ERROR,
    EXIT_OK,
    EXIT_SIGNAL,
    CliRuntime,
    main,
    map_exception_to_exit_code,
    parse_table_selectors,
)
from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader
from oracle2parquet.adapters.outbound.in_memory_extraction import (
    BatchSource,
    InMemoryChunkReader,
    InMemoryDiskSpaceMonitor,
    RecordingBackoff,
)
from oracle2parquet.adapters.outbound.in_memory_planning import (
    InMemoryMinMaxProvider,
    InMemoryPlanningSchemaCatalog,
)
from oracle2parquet.adapters.outbound.parquet_writer import PyArrowParquetWriter
from oracle2parquet.domain.errors import (
    ConfigHashMismatchError,
    ConfigurationError,
    DiskSpaceExhaustedError,
    ExtractionAbortedError,
    RowCountMismatchError,
    UnsupportedOracleTypeError,
)
from oracle2parquet.domain.schema import ColumnSpec, TableIdentifier

ORDERS_ID = TableIdentifier("APP", "ORDERS")
ITEMS_ID = TableIdentifier("APP", "ITEMS")
ORDERS_COLS = (
    ColumnSpec("ID", "NUMBER", precision=18, scale=0),
    ColumnSpec("AMOUNT", "NUMBER", precision=12, scale=2),
    ColumnSpec("CREATED_AT", "DATE"),
    ColumnSpec("STATUS", "VARCHAR2"),
)


def _write_config(
    tmp_path: Path,
    chunk_width: int = 10,
    log_file: Path | None = None,
    extra_table: bool = False,
) -> Path:
    output_dir = tmp_path / "output"
    state_db = tmp_path / "state.db"
    log_line = f'log_file = "{log_file}"\n' if log_file is not None else ""
    extra = (
        '\n[[tables]]\nowner = "APP"\ntable_name = "ITEMS"\nmode = "full"\n'
        if extra_table
        else ""
    )
    content = (
        "[global]\n"
        f'output_dir = "{output_dir}"\n'
        f'state_db_path = "{state_db}"\n'
        "parallelism = 1\n"
        "disk_free_threshold_bytes = 100\n"
        "max_part_bytes = 1000000\n"
        "max_part_rows = 100\n"
        "max_chunks = 100\n"
        f"{log_line}"
        "\n[[tables]]\n"
        'owner = "APP"\n'
        'table_name = "ORDERS"\n'
        'mode = "chunked"\n'
        'split_key = "ID"\n'
        'split_key_type = "int"\n'
        f"chunk_width = {chunk_width}\n"
        "include_null_chunk = true\n"
        f"{extra}"
    )
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(content, encoding="utf-8")
    return cfg_path


def _make_runtime(
    *,
    columns: tuple[ColumnSpec, ...] = ORDERS_COLS,
    available_bytes: int = 10_000_000,
    total_count: int = 3,
    parquet_writer: PyArrowParquetWriter | None = None,
) -> CliRuntime:
    ts = datetime(2025, 1, 1, 0, 0, 0)
    batches: dict[str, BatchSource] = {
        "c000001": [[[1, Decimal("10.00"), ts, "A"]]],
        "c000002": [[[15, Decimal("20.00"), ts, "B"]]],
        "null": [[[None, Decimal("30.00"), ts, "N"]]],
    }
    return CliRuntime(
        schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: columns, ITEMS_ID: columns}),
        min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (0, 20)}),
        chunk_reader=InMemoryChunkReader(batches, total_row_count=total_count),
        disk_monitor=InMemoryDiskSpaceMonitor(available_bytes),
        parquet_writer=parquet_writer,
        backoff=RecordingBackoff(),
    )


def test_cli_help_exits_cleanly() -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["--help"])
    assert exc_info.value.code == EXIT_OK


def test_cli_syntax_error_returns_exit_code_one() -> None:
    assert main(["--nonexistent-option"]) == EXIT_ERROR


def test_parses_repeated_and_comma_separated_table_selectors() -> None:
    parsed = parse_table_selectors(["app.orders,APP.ITEMS", "app.orders"])
    assert parsed == (ORDERS_ID, ITEMS_ID)


def test_maps_domain_signal_and_disk_errors_to_spec_exit_codes() -> None:
    assert map_exception_to_exit_code(UnsupportedOracleTypeError("bad")) == EXIT_ERROR
    assert map_exception_to_exit_code(ConfigHashMismatchError("hash")) == EXIT_ERROR
    assert map_exception_to_exit_code(RowCountMismatchError("rows")) == EXIT_ERROR
    assert map_exception_to_exit_code(ExtractionAbortedError("sig")) == EXIT_SIGNAL
    assert map_exception_to_exit_code(DiskSpaceExhaustedError("disk")) == EXIT_DISK_FULL


def test_e2e_validate_passes_and_rejects_unsupported_oracle_type(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path)
    ok_code = main(["--config", str(cfg), "--validate"], runtime=_make_runtime())
    bad_cols = (*ORDERS_COLS, ColumnSpec("PAYLOAD", "CLOB"))
    bad_code = main(
        ["--config", str(cfg), "--validate"],
        runtime=_make_runtime(columns=bad_cols),
    )

    assert ok_code == EXIT_OK
    assert bad_code == EXIT_ERROR


def test_e2e_extract_evacuate_resume_and_verify_count(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path)
    runtime = _make_runtime(total_count=3)
    code1 = main(["--config", str(cfg), "--verify-count"], runtime=runtime)

    table_dir = tmp_path / "output" / "APP.ORDERS"
    for parquet_file in table_dir.glob("*.parquet"):
        parquet_file.unlink()

    reader2 = InMemoryChunkReader({}, total_row_count=3)
    runtime2 = CliRuntime(
        schema_catalog=runtime.schema_catalog,
        min_max_provider=runtime.min_max_provider,
        chunk_reader=reader2,
        disk_monitor=runtime.disk_monitor,
        backoff=RecordingBackoff(),
    )
    code2 = main(["--config", str(cfg), "--verify-count"], runtime=runtime2)
    manifest = json.loads(
        (tmp_path / "output" / "_manifests" / "tables" / "APP_ORDERS.json").read_text("utf-8")
    )

    assert (code1, code2) == (EXIT_OK, EXIT_OK)
    assert reader2.call_order == []
    assert manifest["total_rows"] == 3
    assert manifest["verification"]["db_count"] == 3


def test_e2e_reset_table_isolates_target_table(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path, extra_table=True)
    runtime = _make_runtime(total_count=3)
    assert main(["--config", str(cfg)], runtime=runtime) == EXIT_OK

    reset_code = main(["--config", str(cfg), "--reset-table", "APP.ORDERS"], runtime=runtime)
    orders_manifest = tmp_path / "output" / "_manifests" / "tables" / "APP_ORDERS.json"
    items_manifest = tmp_path / "output" / "_manifests" / "tables" / "APP_ITEMS.json"

    assert reset_code == EXIT_OK
    assert not (tmp_path / "output" / "APP.ORDERS").exists()
    assert not orders_manifest.exists()
    assert items_manifest.exists()


def test_e2e_disk_guard_config_hash_and_footer_mismatch_exit_codes(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path, chunk_width=10)
    disk_code = main(
        ["--config", str(cfg)],
        runtime=_make_runtime(available_bytes=50),
    )
    footer_code = main(
        ["--config", str(cfg)],
        runtime=_make_runtime(parquet_writer=PyArrowParquetWriter(footer_row_reader=lambda _p: 0)),
    )
    assert main(["--config", str(cfg)], runtime=_make_runtime()) == EXIT_OK
    cfg_changed = _write_config(tmp_path, chunk_width=5)
    hash_code = main(["--config", str(cfg_changed)], runtime=_make_runtime())

    assert (disk_code, footer_code, hash_code) == (EXIT_DISK_FULL, EXIT_ERROR, EXIT_ERROR)


def test_e2e_min_max_drift_records_failed_manifest_and_exits_one(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path)
    ts = datetime(2025, 1, 1, 0, 0, 0)
    calls = {"n": 0}

    class _DriftingMinMax:
        def get_min_max(
            self,
            _t: TableIdentifier,
            _k: str,
            *,
            range_start: object = None,
            range_end: object = None,
        ) -> tuple[int, int]:
            _ = (range_start, range_end)
            calls["n"] += 1
            return (0, 20) if calls["n"] == 1 else (0, 99)

    runtime = CliRuntime(
        schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: ORDERS_COLS}),
        min_max_provider=_DriftingMinMax(),
        chunk_reader=InMemoryChunkReader(
            {"c000001": [[[1, Decimal("1.00"), ts, "A"]]]}, total_row_count=1
        ),
        disk_monitor=InMemoryDiskSpaceMonitor(10_000_000),
        backoff=RecordingBackoff(),
    )
    code = main(["--config", str(cfg)], runtime=runtime)
    manifest = json.loads(
        (tmp_path / "output" / "_manifests" / "tables" / "APP_ORDERS.json").read_text("utf-8")
    )

    assert code == EXIT_ERROR
    assert manifest["status"] == "failed"
    assert manifest["verification"]["min_max_matched"] is False


def test_e2e_redacts_password_in_debug_log_file(tmp_path: Path) -> None:
    log_file = tmp_path / "extract.log"
    cfg = _write_config(tmp_path, log_file=log_file)
    secret = "SuperSecret!Oracle99"
    loader = TomlConfigLoader(
        env={"ORACLE_USER": "scott", "ORACLE_PASSWORD": secret, "ORACLE_DSN": "invalid:1521/orcl"}
    )

    code = main(
        ["--config", str(cfg), "--validate", "--log-level", "DEBUG"],
        runtime=CliRuntime(config_loader=loader, disk_monitor=InMemoryDiskSpaceMonitor(0)),
    )
    log_text = log_file.read_text(encoding="utf-8")

    assert code == EXIT_DISK_FULL
    assert secret not in log_text


def test_config_loader_parses_int_and_one_sided_range(tmp_path: Path) -> None:
    cfg_path = tmp_path / "range_int.toml"
    cfg_path.write_text(
        '[[tables]]\nowner = "APP"\ntable_name = "T1"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 10\n'
        "range_start = 10\nrange_end = 100\n"
        '[[tables]]\nowner = "APP"\ntable_name = "T2"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 10\n'
        "range_start = 5\n",
        encoding="utf-8",
    )
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert cfg.tables[0].range_start == 10
    assert cfg.tables[0].range_end == 100
    assert cfg.tables[1].range_start == 5
    assert cfg.tables[1].range_end is None


def test_config_loader_parses_datetime_date_and_iso_string_ranges(tmp_path: Path) -> None:
    cfg_path = tmp_path / "range_dt.toml"
    cfg_path.write_text(
        '[[tables]]\nowner = "APP"\ntable_name = "T1"\nmode = "chunked"\n'
        'split_key = "CREATED_AT"\nsplit_key_type = "datetime"\nchunk_width = "1d"\n'
        "range_start = 2026-01-01\nrange_end = 2026-01-31T23:59:59\n"
        '[[tables]]\nowner = "APP"\ntable_name = "T2"\nmode = "chunked"\n'
        'split_key = "CREATED_AT"\nsplit_key_type = "datetime"\nchunk_width = "1d"\n'
        'range_start = "2026-02-01"\nrange_end = "2026-02-28T12:30:00"\n',
        encoding="utf-8",
    )
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert cfg.tables[0].range_start == datetime(2026, 1, 1, 0, 0, 0)
    assert cfg.tables[0].range_end == datetime(2026, 1, 31, 23, 59, 59)
    assert cfg.tables[1].range_start == datetime(2026, 2, 1, 0, 0, 0)
    assert cfg.tables[1].range_end == datetime(2026, 2, 28, 12, 30, 0)


@pytest.mark.parametrize(
    "table_toml",
    [
        'mode = "chunked"\nsplit_key = "DT"\nsplit_key_type = "datetime"\n'
        'chunk_width = "1d"\nrange_start = 2026-01-01T00:00:00Z\n',
        'mode = "chunked"\nsplit_key = "DT"\nsplit_key_type = "datetime"\n'
        'chunk_width = "1d"\nrange_start = "2026-01-01T00:00:00+09:00"\n',
        'mode = "chunked"\nsplit_key = "ID"\nsplit_key_type = "int"\n'
        "chunk_width = 10\nrange_start = true\n",
        'mode = "full"\nrange_start = 1\n',
    ],
)
def test_config_loader_rejects_invalid_range_configs(tmp_path: Path, table_toml: str) -> None:
    cfg_path = tmp_path / "bad_range.toml"
    cfg_path.write_text(
        f'[[tables]]\nowner = "APP"\ntable_name = "T1"\n{table_toml}',
        encoding="utf-8",
    )
    with pytest.raises(ConfigurationError):
        TomlConfigLoader().load_app_config(cfg_path)
