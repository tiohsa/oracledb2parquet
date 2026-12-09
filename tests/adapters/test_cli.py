"""Unit and E2E behavior tests for CLI inbound adapter (SPEC.md section 10 AC 1-7)."""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
import pytest

import oracle2parquet.adapters.inbound.cli as cli_mod
from oracle2parquet.adapters.inbound.cli import (
    EXIT_DISK_FULL,
    EXIT_ERROR,
    EXIT_OK,
    EXIT_SIGNAL,
    CliRuntime,
    main,
    map_exception_to_exit_code,
    parse_table_selectors,
    select_target_tables,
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
from oracle2parquet.adapters.outbound.in_memory_recommendation import (
    InMemoryHostResourceProvider,
    InMemoryTableStatsProvider,
)
from oracle2parquet.adapters.outbound.parquet_writer import PyArrowParquetWriter
from oracle2parquet.domain.config import AppConfig, TableConfig
from oracle2parquet.domain.errors import (
    ConfigHashMismatchError,
    ConfigurationError,
    DiskSpaceExhaustedError,
    ExtractionAbortedError,
    RowCountMismatchError,
    UnsupportedOracleTypeError,
)
from oracle2parquet.domain.recommendation import HostResources, TableStats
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
    extra_global: str = "",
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
        f"{extra_global}"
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


def test_e2e_disk_guard_returns_exit_disk_full(tmp_path: Path) -> None:
    log_file = tmp_path / "disk.log"
    cfg = _write_config(tmp_path, chunk_width=10, log_file=log_file)
    code = main(["--config", str(cfg)], runtime=_make_runtime(available_bytes=50))

    assert code == EXIT_DISK_FULL
    assert "insufficient free disk space" in log_file.read_text(encoding="utf-8")


def test_e2e_footer_mismatch_returns_exit_error(tmp_path: Path) -> None:
    log_file = tmp_path / "footer.log"
    cfg = _write_config(tmp_path, chunk_width=10, log_file=log_file)
    writer = PyArrowParquetWriter(footer_row_reader=lambda _p: 0)
    code = main(["--config", str(cfg)], runtime=_make_runtime(parquet_writer=writer))

    assert code == EXIT_ERROR
    assert "footer row count mismatch" in log_file.read_text(encoding="utf-8")
    assert list((tmp_path / "output" / "APP.ORDERS").glob("*.parquet")) == []


def test_e2e_config_hash_mismatch_returns_exit_error(tmp_path: Path) -> None:
    log_file = tmp_path / "hash.log"
    cfg = _write_config(tmp_path, chunk_width=10, log_file=log_file)
    assert main(["--config", str(cfg)], runtime=_make_runtime()) == EXIT_OK

    cfg_changed = _write_config(tmp_path, chunk_width=5, log_file=log_file)
    code = main(["--config", str(cfg_changed)], runtime=_make_runtime())

    assert code == EXIT_ERROR
    assert "config hash mismatch" in log_file.read_text(encoding="utf-8")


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

    class _SecretLeakingDiskMonitor:
        def ensure_free_space(self, path: Path, required_bytes: int) -> int:
            _ = (path, required_bytes)
            raise DiskSpaceExhaustedError(f"disk full near {secret}")

    code = main(
        ["--config", str(cfg), "--validate", "--log-level", "DEBUG"],
        runtime=CliRuntime(config_loader=loader, disk_monitor=_SecretLeakingDiskMonitor()),
    )
    log_text = log_file.read_text(encoding="utf-8")

    assert code == EXIT_DISK_FULL
    assert log_text != ""
    assert secret not in log_text
    assert "[REDACTED]" in log_text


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
    ("table_toml", "expected_match"),
    [
        (
            'mode = "chunked"\nsplit_key = "DT"\nsplit_key_type = "datetime"\n'
            'chunk_width = "1d"\nrange_start = 2026-01-01T00:00:00Z\n',
            "must not include a timezone",
        ),
        (
            'mode = "chunked"\nsplit_key = "DT"\nsplit_key_type = "datetime"\n'
            'chunk_width = "1d"\nrange_start = "2026-01-01T00:00:00+09:00"\n',
            "must not include a timezone",
        ),
        (
            'mode = "chunked"\nsplit_key = "ID"\nsplit_key_type = "int"\n'
            "chunk_width = 10\nrange_start = true\n",
            "int range_start must be an integer",
        ),
        (
            'mode = "full"\nrange_start = 1\n',
            "range_start/range_end requires chunked mode",
        ),
    ],
)
def test_config_loader_rejects_invalid_range_configs(
    tmp_path: Path, table_toml: str, expected_match: str
) -> None:
    cfg_path = tmp_path / "bad_range.toml"
    cfg_path.write_text(
        f'[[tables]]\nowner = "APP"\ntable_name = "T1"\n{table_toml}',
        encoding="utf-8",
    )
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)


def test_cli_version_exits_cleanly(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["--version"])
    assert exc_info.value.code == EXIT_OK
    assert "oracle2parquet 0.1.0" in capsys.readouterr().out


def test_select_target_tables_defaults_and_rejects_invalid_selectors() -> None:
    t1 = TableConfig(owner="APP", table_name="ORDERS", enabled=True)
    t2 = TableConfig(owner="APP", table_name="ITEMS", enabled=False)
    app_cfg = AppConfig(tables=(t1, t2))
    empty_cfg = AppConfig(tables=(t2,))

    assert select_target_tables(app_cfg, []) == (t1,)
    assert select_target_tables(app_cfg, ["APP.ITEMS", "APP.ORDERS"]) == (t2, t1)
    with pytest.raises(ConfigurationError, match="no enabled tables"):
        select_target_tables(empty_cfg, [])
    with pytest.raises(ConfigurationError, match="not defined in config"):
        select_target_tables(app_cfg, ["APP.MISSING"])
    with pytest.raises(ConfigurationError, match="did not specify any table identifiers"):
        select_target_tables(app_cfg, [" , "])


def test_e2e_table_flag_extracts_only_selected_tables(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path, extra_table=True)
    runtime = _make_runtime(total_count=3)
    code = main(["--config", str(cfg), "--table", "APP.ITEMS"], runtime=runtime)

    assert code == EXIT_OK
    assert (tmp_path / "output" / "_manifests" / "tables" / "APP_ITEMS.json").exists()
    assert not (tmp_path / "output" / "APP.ORDERS").exists()


def test_e2e_validate_rejects_config_hash_mismatch_and_max_chunks(tmp_path: Path) -> None:
    log_file = tmp_path / "val.log"
    cfg = _write_config(tmp_path, chunk_width=10, log_file=log_file)
    assert main(["--config", str(cfg)], runtime=_make_runtime()) == EXIT_OK

    cfg_hash = _write_config(tmp_path, chunk_width=5, log_file=log_file)
    hash_code = main(["--config", str(cfg_hash), "--validate"], runtime=_make_runtime())

    cfg_max = _write_config(tmp_path, chunk_width=1, log_file=log_file)
    max_code = main(["--config", str(cfg_max), "--validate"], runtime=_make_runtime())

    assert (hash_code, max_code) == (EXIT_ERROR, EXIT_ERROR)
    assert "config hash mismatch" in log_file.read_text(encoding="utf-8")


def test_e2e_writes_ready_jsonl_and_skips_completed_on_rerun(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path)
    assert main(["--config", str(cfg)], runtime=_make_runtime(total_count=3)) == EXIT_OK

    ready_path = tmp_path / "output" / "_manifests" / "tables" / "APP_ORDERS.ready.jsonl"
    first_lines = ready_path.read_text(encoding="utf-8").splitlines()

    reader2 = InMemoryChunkReader({}, total_row_count=3)
    runtime2 = CliRuntime(
        schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: ORDERS_COLS}),
        min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (0, 20)}),
        chunk_reader=reader2,
        disk_monitor=InMemoryDiskSpaceMonitor(10_000_000),
        backoff=RecordingBackoff(),
    )
    assert main(["--config", str(cfg)], runtime=runtime2) == EXIT_OK
    assert len(first_lines) == 3
    assert reader2.call_order == []
    assert ready_path.read_text(encoding="utf-8").splitlines() == first_lines


def test_keyboard_interrupt_maps_to_exit_signal(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path)

    class _InterruptMonitor:
        def ensure_free_space(self, path: Path, required_bytes: int) -> int:
            _ = (path, required_bytes)
            raise KeyboardInterrupt

    code = main(
        ["--config", str(cfg), "--validate"],
        runtime=CliRuntime(
            schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: ORDERS_COLS}),
            min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (0, 20)}),
            chunk_reader=InMemoryChunkReader({}, total_row_count=0),
            disk_monitor=_InterruptMonitor(),
        ),
    )
    assert map_exception_to_exit_code(KeyboardInterrupt()) == EXIT_SIGNAL
    assert code == EXIT_SIGNAL


def test_e2e_logs_table_and_total_elapsed_time_and_verify_count(tmp_path: Path) -> None:
    log_file = tmp_path / "extract_timing.log"
    cfg = _write_config(tmp_path, log_file=log_file)
    code = main(["--config", str(cfg), "--verify-count"], runtime=_make_runtime(total_count=3))
    log_text = log_file.read_text(encoding="utf-8")

    assert code == EXIT_OK
    assert "starting table APP.ORDERS" in log_text
    assert re.search(
        r"completed table APP\.ORDERS: rows=3 skipped=0 elapsed=\d+\.\d+s manifest=",
        log_text,
    )
    assert "verify_count db_count=3 min_max_matched=True" in log_text
    assert re.search(r"completed extraction: tables=1 elapsed=\d+\.\d+s", log_text)


def test_e2e_debug_mode_emits_redacted_traceback_in_log_file(tmp_path: Path) -> None:
    secret = "SuperSecret!Trace42"
    loader = TomlConfigLoader(
        env={"ORACLE_USER": "scott", "ORACLE_PASSWORD": secret, "ORACLE_DSN": "invalid:1521/orcl"}
    )

    class _SecretLeakingMonitor:
        def ensure_free_space(self, path: Path, required_bytes: int) -> int:
            _ = (path, required_bytes)
            raise DiskSpaceExhaustedError(f"disk full near {secret}")

    log_debug = tmp_path / "debug.log"
    log_info = tmp_path / "info.log"
    (tmp_path / "d").mkdir(exist_ok=True)
    (tmp_path / "i").mkdir(exist_ok=True)
    cfg_debug = _write_config(tmp_path / "d", log_file=log_debug)
    cfg_info = _write_config(tmp_path / "i", log_file=log_info)

    main(
        ["--config", str(cfg_debug), "--validate", "--log-level", "DEBUG"],
        runtime=CliRuntime(config_loader=loader, disk_monitor=_SecretLeakingMonitor()),
    )
    main(
        ["--config", str(cfg_info), "--validate", "--log-level", "INFO"],
        runtime=CliRuntime(config_loader=loader, disk_monitor=_SecretLeakingMonitor()),
    )
    debug_text = log_debug.read_text(encoding="utf-8")
    info_text = log_info.read_text(encoding="utf-8")

    assert "Traceback (most recent call last):" in debug_text
    assert secret not in debug_text
    assert "[REDACTED]" in debug_text
    assert "Traceback (most recent call last):" not in info_text


def test_execute_cli_passes_active_logger_to_oracle_thin_adapter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured: list[logging.Logger | None] = []

    class _SpyOracleAdapter:
        def __init__(
            self,
            credentials: object,
            *,
            logger: logging.Logger | None = None,
            **kwargs: object,
        ) -> None:
            _ = (credentials, kwargs)
            captured.append(logger)

        def list_columns(self, table: TableIdentifier) -> tuple[ColumnSpec, ...]:
            _ = table
            return ORDERS_COLS

        def get_min_max(
            self, table: TableIdentifier, split_key: str, **_kwargs: object
        ) -> tuple[int, int]:
            _ = (table, split_key)
            return (0, 20)

    monkeypatch.setattr(cli_mod, "OracleThinAdapter", _SpyOracleAdapter)
    cfg = _write_config(tmp_path)
    loader = TomlConfigLoader(
        env={"ORACLE_USER": "scott", "ORACLE_PASSWORD": "pw", "ORACLE_DSN": "db:1521/orcl"}
    )
    code = main(
        ["--config", str(cfg), "--validate", "--log-level", "DEBUG"],
        runtime=CliRuntime(config_loader=loader, disk_monitor=InMemoryDiskSpaceMonitor(10_000_000)),
    )

    assert code == EXIT_OK
    assert len(captured) == 1
    assert isinstance(captured[0], logging.Logger)
    assert captured[0].isEnabledFor(logging.DEBUG)


def test_e2e_cli_extracts_joined_selected_columns_and_detects_hash_change(
    tmp_path: Path,
) -> None:
    base_toml = (
        f'[global]\noutput_dir = "{tmp_path / "output"}"\n'
        f'state_db_path = "{tmp_path / "state.db"}"\n'
        "disk_free_threshold_bytes = 1000\nmax_part_bytes = 100000\n\n"
        '[[tables]]\nowner = "APP"\ntable_name = "ORDERS"\nalias = "O"\n'
        'columns = ["O.ID", { source = "C.NAME", alias = "CUSTOMER_NAME" }]\n'
        '[[tables.joins]]\ntype = "left"\nowner = "APP"\ntable_name = "CUSTOMERS"\nalias = "C"\n'
        'on = [{ left = "O.CID", right = "C.ID" }]\n'
    )
    cfg = tmp_path / "join.toml"
    cfg.write_text(base_toml, encoding="utf-8")
    catalog = InMemoryPlanningSchemaCatalog(
        {
            ORDERS_ID: (
                ColumnSpec("ID", "NUMBER", 18, 0),
                ColumnSpec("CID", "NUMBER", 18, 0),
                ColumnSpec("IGNORED_CLOB", "CLOB"),
            ),
            TableIdentifier("APP", "CUSTOMERS"): (
                ColumnSpec("ID", "NUMBER", 18, 0), ColumnSpec("NAME", "VARCHAR2"),
            ),
        }
    )
    runtime = CliRuntime(
        schema_catalog=catalog,
        min_max_provider=InMemoryMinMaxProvider({}),
        chunk_reader=InMemoryChunkReader({"full": [[[1, "Alice"]]]}, total_row_count=1),
        disk_monitor=InMemoryDiskSpaceMonitor(10_000_000),
        backoff=RecordingBackoff(),
    )
    assert main(["--config", str(cfg)], runtime=runtime) == EXIT_OK
    pq_files = list((tmp_path / "output" / "APP.ORDERS").glob("*.parquet"))
    assert len(pq_files) == 1
    assert pq.read_schema(pq_files[0]).names == ["ID", "CUSTOMER_NAME"]
    cfg.write_text(base_toml.replace('"O.ID", ', ""), encoding="utf-8")
    assert main(["--config", str(cfg), "--validate"], runtime=runtime) == EXIT_ERROR


def test_e2e_cli_rotates_log_file_within_backup_limit(tmp_path: Path) -> None:
    log_file = tmp_path / "cli_rot.log"
    cfg = _write_config(
        tmp_path,
        log_file=log_file,
        extra_global="log_max_bytes = 120\nlog_backup_count = 2\n",
    )
    code = main(["--config", str(cfg), "--verify-count"], runtime=_make_runtime(total_count=3))
    backups = list(tmp_path.glob("cli_rot.log.20*"))

    assert code == EXIT_OK
    assert log_file.is_file()
    assert 1 <= len(backups) <= 2


def test_e2e_cli_redacts_secret_across_rotated_log_generations(tmp_path: Path) -> None:
    log_file = tmp_path / "cli_sec.log"
    secret = "CliRotSecret#2026"
    cfg = _write_config(
        tmp_path,
        log_file=log_file,
        extra_table=True,
        extra_global="log_max_bytes = 90\nlog_backup_count = 3\n",
    )
    loader = TomlConfigLoader(
        env={"ORACLE_USER": "scott", "ORACLE_PASSWORD": secret, "ORACLE_DSN": "db:1521/orcl"}
    )

    class _FailSecondCatalog(InMemoryPlanningSchemaCatalog):
        def list_columns(self, table: TableIdentifier) -> tuple[ColumnSpec, ...]:
            if table == ITEMS_ID:
                raise DiskSpaceExhaustedError(f"failed near {secret}")
            return super().list_columns(table)

    runtime = CliRuntime(
        config_loader=loader,
        schema_catalog=_FailSecondCatalog({ORDERS_ID: ORDERS_COLS}),
        min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (0, 20)}),
        disk_monitor=InMemoryDiskSpaceMonitor(10_000_000),
    )
    code = main(["--config", str(cfg), "--validate", "--log-level", "DEBUG"], runtime=runtime)
    all_logs = [p.read_text(encoding="utf-8") for p in tmp_path.glob("cli_sec.log*")]

    assert code == EXIT_DISK_FULL
    assert len(all_logs) >= 2
    assert all(secret not in text for text in all_logs)
    assert any("[REDACTED]" in text for text in all_logs)


def test_e2e_cli_rejects_invalid_log_rotation_config(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _write_config(
        tmp_path,
        extra_global="log_max_bytes = 1024\nlog_backup_count = 0\n",
    )
    code = main(["--config", str(cfg), "--validate"], runtime=_make_runtime())
    captured = capsys.readouterr()

    assert code == EXIT_ERROR
    assert "log_backup_count must be at least 1" in captured.out


def test_validate_outputs_recommendations_without_modifying_config(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _write_config(tmp_path)
    before = cfg.read_text(encoding="utf-8")
    runtime = CliRuntime(
        schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: ORDERS_COLS}),
        min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (1, 100)}),
        chunk_reader=InMemoryChunkReader({}),
        disk_monitor=InMemoryDiskSpaceMonitor(10_000_000),
        host_resource_provider=InMemoryHostResourceProvider(
            HostResources(4, 16 * 1024**3, 200 * 1024**3, 180 * 1024**3)
        ),
        table_stats_provider=InMemoryTableStatsProvider(
            {ORDERS_ID: TableStats(num_rows=500_000, avg_row_len=128)}
        ),
    )

    code = main(["--config", str(cfg), "--validate"], runtime=runtime)
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert "recommended [global]:" in out
    assert "recommended table APP.ORDERS:" in out
    assert cfg.read_text(encoding="utf-8") == before
    assert not (tmp_path / "config.toml.bak").exists()


def test_validate_apply_recommendations_updates_config_and_revalidates(tmp_path: Path) -> None:
    cfg = _write_config(tmp_path)
    runtime = CliRuntime(
        schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: ORDERS_COLS}),
        min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (1, 100)}),
        chunk_reader=InMemoryChunkReader({}),
        disk_monitor=InMemoryDiskSpaceMonitor(100 * 1024**3),
        host_resource_provider=InMemoryHostResourceProvider(
            HostResources(4, 16 * 1024**3, 200 * 1024**3, 180 * 1024**3)
        ),
        table_stats_provider=InMemoryTableStatsProvider(
            {ORDERS_ID: TableStats(num_rows=500_000, avg_row_len=128)}
        ),
    )

    first = main(["--config", str(cfg), "--validate", "--apply-recommendations"], runtime=runtime)
    second = main(["--config", str(cfg), "--validate"], runtime=runtime)
    reloaded = TomlConfigLoader().load_app_config(cfg)

    assert (first, second) == (EXIT_OK, EXIT_OK)
    assert (tmp_path / "config.toml.bak").is_file()
    assert reloaded.disk_free_threshold_bytes == 20 * 1024**3


def test_apply_recommendations_requires_validate_and_skips_on_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _write_config(tmp_path)
    before = cfg.read_text(encoding="utf-8")

    err_code = main(["--config", str(cfg), "--apply-recommendations"], runtime=_make_runtime())
    err_out = capsys.readouterr().out
    disk_fail = main(
        ["--config", str(cfg), "--validate", "--apply-recommendations"],
        runtime=_make_runtime(available_bytes=1),
    )

    assert err_code == EXIT_ERROR
    assert "--apply-recommendations requires --validate" in err_out
    assert disk_fail == EXIT_DISK_FULL
    assert cfg.read_text(encoding="utf-8") == before
    assert not (tmp_path / "config.toml.bak").exists()


def test_validate_apply_skips_chunk_width_when_table_run_exists(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _write_config(tmp_path, chunk_width=10)
    runtime = CliRuntime(
        schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: ORDERS_COLS}),
        min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (0, 20)}),
        chunk_reader=InMemoryChunkReader(
            {"c000001": [[[1, Decimal("10"), datetime(2025, 1, 1), "A"]]],
             "c000002": [[[15, Decimal("20"), datetime(2025, 1, 1), "B"]]],
             "null": [[[None, Decimal("30"), datetime(2025, 1, 1), "N"]]]}
        ),
        disk_monitor=InMemoryDiskSpaceMonitor(100 * 1024**3),
        backoff=RecordingBackoff(),
        host_resource_provider=InMemoryHostResourceProvider(
            HostResources(4, 16 * 1024**3, 200 * 1024**3, 180 * 1024**3)
        ),
    )
    assert main(["--config", str(cfg)], runtime=runtime) == EXIT_OK
    code = main(["--config", str(cfg), "--validate", "--apply-recommendations"], runtime=runtime)
    out = capsys.readouterr().out

    assert code == EXIT_OK
    assert "skip chunk_width update for APP.ORDERS" in out
    assert TomlConfigLoader().load_app_config(cfg).tables[0].chunk_width == 10


def test_validate_warns_when_available_disk_below_recommended_threshold(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _write_config(tmp_path)
    low_runtime = CliRuntime(
        schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: ORDERS_COLS}),
        min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (1, 100)}),
        chunk_reader=InMemoryChunkReader({}),
        disk_monitor=InMemoryDiskSpaceMonitor(10 * 1024**3),
        host_resource_provider=InMemoryHostResourceProvider(
            HostResources(4, 16 * 1024**3, 200 * 1024**3, 10 * 1024**3)
        ),
    )
    ok_runtime = CliRuntime(
        schema_catalog=InMemoryPlanningSchemaCatalog({ORDERS_ID: ORDERS_COLS}),
        min_max_provider=InMemoryMinMaxProvider({(ORDERS_ID, "ID"): (1, 100)}),
        chunk_reader=InMemoryChunkReader({}),
        disk_monitor=InMemoryDiskSpaceMonitor(100 * 1024**3),
        host_resource_provider=InMemoryHostResourceProvider(
            HostResources(4, 16 * 1024**3, 200 * 1024**3, 100 * 1024**3)
        ),
    )

    low_code = main(["--config", str(cfg), "--validate"], runtime=low_runtime)
    low_out = capsys.readouterr().out
    ok_code = main(["--config", str(cfg), "--validate"], runtime=ok_runtime)
    ok_out = capsys.readouterr().out

    assert (low_code, ok_code) == (EXIT_OK, EXIT_OK)
    assert "WARNING" in low_out
    assert "exit=3" in low_out
    assert "may trigger disk guard" not in ok_out
