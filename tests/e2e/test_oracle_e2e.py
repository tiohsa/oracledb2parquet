"""Live Oracle Free E2E tests covering SPEC.md section 10 acceptance criteria."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from oracle2parquet.adapters.inbound.cli import EXIT_DISK_FULL, EXIT_ERROR, EXIT_OK
from oracle2parquet.adapters.outbound.sqlite_state_repository import SqliteStateRepository
from oracle2parquet.domain.schema import TableIdentifier
from tests.e2e.helpers import (
    E2EGlobalOptions,
    OracleE2EEnv,
    read_manifest,
    read_table_parquet_rows,
    run_cli_with_env,
    write_e2e_config,
)

ORDERS_TOML = (
    '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
    'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 10\ninclude_null_chunk = true\n'
)
ITEMS_TOML = '[[tables]]\nowner = "E2E_APP"\ntable_name = "ITEMS"\nmode = "full"\n'


@pytest.mark.e2e
def test_e2e_validate_passes_and_rejects_unsupported_clob(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    ok_cfg = write_e2e_config(tmp_path / "ok", f"{ORDERS_TOML}\n{ITEMS_TOML}")
    bad_cfg = write_e2e_config(
        tmp_path / "bad",
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "BAD_CLOB"\nmode = "full"\n',
    )

    assert run_cli_with_env(["--config", str(ok_cfg), "--validate"], oracle_e2e_env) == EXIT_OK
    assert run_cli_with_env(["--config", str(bad_cfg), "--validate"], oracle_e2e_env) == EXIT_ERROR


@pytest.mark.e2e
def test_e2e_full_extraction_and_verify_count(tmp_path: Path, oracle_e2e_env: OracleE2EEnv) -> None:
    cfg = write_e2e_config(tmp_path, ITEMS_TOML)
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    files, schema_types, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ITEMS")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "ITEMS")

    assert code == EXIT_OK
    assert len(files) == 1
    assert schema_types == {"ITEM_ID": "int64", "NAME": "string"}
    assert sorted(rows, key=lambda r: int(r["ITEM_ID"])) == [
        {"ITEM_ID": 101, "NAME": "Alpha"},
        {"ITEM_ID": 102, "NAME": "日本語アイテム"},
    ]
    assert manifest["verification"]["db_count"] == 2


@pytest.mark.e2e
def test_e2e_chunked_int_with_null_chunk_and_verify_count(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, ORDERS_TOML)
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    files, schema_types, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ORDERS")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "ORDERS")

    assert code == EXIT_OK
    assert len(files) == 3
    assert schema_types["AMOUNT"] == "decimal128(12, 2)"
    assert schema_types["QTY"] == "decimal128(38, 0)"
    assert (len(rows), manifest["verification"]["db_count"]) == (4, 4)


@pytest.mark.e2e
def test_e2e_chunked_datetime_with_range_bounds(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
        'split_key = "CREATED_AT"\nsplit_key_type = "datetime"\nchunk_width = "1d"\n'
        'range_start = "2026-01-01T00:00:00"\nrange_end = "2026-01-02T23:59:59"\n',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ORDERS")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "ORDERS")
    by_id = {int(r["ID"]): r for r in rows}

    assert code == EXIT_OK
    assert sorted(by_id) == [1, 5]
    assert by_id[1]["UPDATED_TS"] == datetime(2026, 1, 1, 8, 30, 0, 123456)
    assert manifest["verification"]["db_count"] == 2


@pytest.mark.e2e
def test_e2e_empty_table_produces_no_parquet_and_completes(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "EMPTY_TBL"\nmode = "full"\n',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    files, _, _ = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "EMPTY_TBL")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "EMPTY_TBL")

    assert code == EXIT_OK
    assert files == []
    assert manifest["status"] == "completed"
    assert manifest["total_rows"] == 0


@pytest.mark.e2e
def test_e2e_evacuate_resume_and_config_hash_guard(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, ORDERS_TOML)
    assert run_cli_with_env(["--config", str(cfg)], oracle_e2e_env) == EXIT_OK
    for parquet_file in (tmp_path / "output" / "E2E_APP.ORDERS").glob("*.parquet"):
        parquet_file.unlink()

    assert run_cli_with_env(["--config", str(cfg)], oracle_e2e_env) == EXIT_OK
    changed = write_e2e_config(tmp_path, ORDERS_TOML.replace("chunk_width = 10", "chunk_width = 5"))
    assert run_cli_with_env(["--config", str(changed)], oracle_e2e_env) == EXIT_ERROR


@pytest.mark.e2e
def test_e2e_reset_table_isolates_target_table(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, f"{ORDERS_TOML}\n{ITEMS_TOML}")
    extract_code = run_cli_with_env(["--config", str(cfg)], oracle_e2e_env)
    reset_code = run_cli_with_env(
        ["--config", str(cfg), "--reset-table", "E2E_APP.ORDERS"], oracle_e2e_env
    )

    assert (extract_code, reset_code) == (EXIT_OK, EXIT_OK)
    assert not (tmp_path / "output" / "E2E_APP.ORDERS").exists()
    assert (tmp_path / "output" / "_manifests" / "tables" / "E2E_APP_ITEMS.json").exists()


@pytest.mark.e2e
def test_e2e_redacts_oracle_password_in_logs(tmp_path: Path, oracle_e2e_env: OracleE2EEnv) -> None:
    log_file = tmp_path / "e2e.log"
    cfg = write_e2e_config(tmp_path, ITEMS_TOML, log_file=log_file)
    code = run_cli_with_env(
        ["--config", str(cfg), "--validate", "--log-level", "DEBUG"],
        oracle_e2e_env,
    )
    log_text = log_file.read_text(encoding="utf-8")

    assert code == EXIT_OK
    assert oracle_e2e_env.reader_password not in log_text


@pytest.mark.e2e
def test_e2e_types_mapping_decimal38_char_ts3_and_empty_string_null(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "TYPES_TBL"\nmode = "full"\n',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, schema_types, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "TYPES_TBL")
    by_id = {int(r["ID"]): r for r in rows}

    assert code == EXIT_OK
    assert (
        schema_types["BIG_NUM"],
        schema_types["CODE"],
        schema_types["NCODE"],
        schema_types["TS3"],
    ) == ("decimal128(38, 0)", "string", "string", "timestamp[us]")
    assert (by_id[1]["BIG_NUM"], by_id[2]["BIG_NUM"]) == (
        Decimal("12345678901234567890123456789012345678"),
        Decimal("-98765432109876543210987654321098765432"),
    )
    assert (
        by_id[1]["CODE"].strip(),
        by_id[1]["NCODE"].strip(),
        by_id[1]["TS3"],
    ) == ("AB", "日本語", datetime(2026, 2, 1, 10, 20, 30, 123000))
    assert (by_id[1]["OPT_TXT"], by_id[2]["OPT_TXT"]) == (None, "present")


@pytest.mark.e2e
def test_e2e_all_null_split_key_generates_only_null_chunk(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ALL_NULL_TBL"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 10\ninclude_null_chunk = true\n',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    files, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ALL_NULL_TBL")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "ALL_NULL_TBL")
    with SqliteStateRepository(tmp_path / "state.db") as state_repo:
        run = state_repo.get_table_run(TableIdentifier("E2E_APP", "ALL_NULL_TBL"))

    assert (code, len(files), len(rows), manifest["verification"]["db_count"]) == (EXIT_OK, 1, 2, 2)
    assert files[0].name.endswith("_null_part000001.parquet")
    assert run is not None
    assert (run.initial_min, run.initial_max) == (None, None)


@pytest.mark.e2e
@pytest.mark.parametrize("table_name", ["BAD_UNBOUNDED_NUM", "BAD_TS9", "BAD_TS_TZ"])
def test_e2e_validate_rejects_unsupported_oracle_types(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv, table_name: str
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        f'[[tables]]\nowner = "E2E_APP"\ntable_name = "{table_name}"\nmode = "full"\n',
    )
    assert run_cli_with_env(["--config", str(cfg), "--validate"], oracle_e2e_env) == EXIT_ERROR


@pytest.mark.e2e
def test_e2e_max_chunks_exceeded_returns_exit_error(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "BULK_TBL"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 1\n',
        options=E2EGlobalOptions(max_chunks=5),
    )
    assert run_cli_with_env(["--config", str(cfg)], oracle_e2e_env) == EXIT_ERROR


@pytest.mark.e2e
def test_e2e_cli_syntax_error_returns_exit_error(oracle_e2e_env: OracleE2EEnv) -> None:
    assert run_cli_with_env(["--unknown-flag"], oracle_e2e_env) == EXIT_ERROR


@pytest.mark.e2e
def test_e2e_table_flag_selectively_extracts_only_target_table(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, f"{ORDERS_TOML}\n{ITEMS_TOML}")
    code = run_cli_with_env(
        ["--config", str(cfg), "--table", "E2E_APP.ITEMS", "--verify-count"],
        oracle_e2e_env,
    )
    files, _, _ = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ITEMS")

    assert code == EXIT_OK
    assert len(files) == 1
    assert not (tmp_path / "output" / "E2E_APP.ORDERS").exists()
    assert not (tmp_path / "output" / "_manifests" / "tables" / "E2E_APP_ORDERS.json").exists()


@pytest.mark.e2e
def test_e2e_disk_space_guard_returns_exit_disk_full(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        ITEMS_TOML,
        options=E2EGlobalOptions(disk_free_threshold_bytes=10**16),
    )
    assert run_cli_with_env(["--config", str(cfg)], oracle_e2e_env) == EXIT_DISK_FULL
