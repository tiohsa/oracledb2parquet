"""Live Oracle Free E2E tests covering SPEC.md section 10 acceptance criteria."""

from __future__ import annotations

import re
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
    file_mode_bits,
    read_manifest,
    read_sqlite_chunk_statuses,
    read_table_parquet_rows,
    run_cli_subprocess,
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
    ok_rc, _, _ = run_cli_subprocess(["--config", str(ok_cfg), "--validate"], oracle_e2e_env)
    bad_rc, bad_out, bad_err = run_cli_subprocess(
        ["--config", str(bad_cfg), "--validate"], oracle_e2e_env
    )

    assert ok_rc == EXIT_OK
    assert bad_rc == EXIT_ERROR
    assert "unsupported Oracle type" in (bad_out + bad_err)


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
    first_rc = run_cli_with_env(["--config", str(cfg)], oracle_e2e_env)
    orders_dir = tmp_path / "output" / "E2E_APP.ORDERS"
    for parquet_file in orders_dir.glob("*.parquet"):
        parquet_file.unlink()

    resume_rc = run_cli_with_env(["--config", str(cfg)], oracle_e2e_env)
    recreated = list(orders_dir.glob("*.parquet"))
    changed = write_e2e_config(tmp_path, ORDERS_TOML.replace("chunk_width = 10", "chunk_width = 5"))
    hash_rc, hash_out, hash_err = run_cli_subprocess(["--config", str(changed)], oracle_e2e_env)

    assert (first_rc, resume_rc) == (EXIT_OK, EXIT_OK)
    assert recreated == []
    assert hash_rc == EXIT_ERROR
    assert "config hash mismatch" in (hash_out + hash_err)


@pytest.mark.e2e
def test_e2e_reset_table_isolates_target_table(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, f"{ORDERS_TOML}\n{ITEMS_TOML}")
    extract_code = run_cli_with_env(["--config", str(cfg)], oracle_e2e_env)
    reset_code = run_cli_with_env(
        ["--config", str(cfg), "--reset-table", "E2E_APP.ORDERS"], oracle_e2e_env
    )
    manifests_dir = tmp_path / "output" / "_manifests" / "tables"
    reextract_code = run_cli_with_env(
        ["--config", str(cfg), "--table", "E2E_APP.ORDERS", "--verify-count"], oracle_e2e_env
    )
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ORDERS")

    assert (extract_code, reset_code, reextract_code) == (EXIT_OK, EXIT_OK, EXIT_OK)
    assert (manifests_dir / "E2E_APP_ITEMS.json").exists()
    assert (manifests_dir / "E2E_APP_ORDERS.json").exists()
    assert len(rows) == 4


@pytest.mark.e2e
def test_e2e_reset_table_clears_manifest_ready_and_sqlite(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, f"{ORDERS_TOML}\n{ITEMS_TOML}")
    run_cli_with_env(["--config", str(cfg)], oracle_e2e_env)
    reset_code = run_cli_with_env(
        ["--config", str(cfg), "--reset-table", "E2E_APP.ORDERS"], oracle_e2e_env
    )
    manifests_dir = tmp_path / "output" / "_manifests" / "tables"
    with SqliteStateRepository(tmp_path / "state.db") as state_repo:
        orders_run = state_repo.get_table_run(TableIdentifier("E2E_APP", "ORDERS"))
        items_run = state_repo.get_table_run(TableIdentifier("E2E_APP", "ITEMS"))

    assert reset_code == EXIT_OK
    assert not (tmp_path / "output" / "E2E_APP.ORDERS").exists()
    assert not (manifests_dir / "E2E_APP_ORDERS.json").exists()
    assert not (manifests_dir / "E2E_APP_ORDERS.ready.jsonl").exists()
    assert (orders_run is None, items_run is not None) == (True, True)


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
    assert bool(log_text.strip())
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
@pytest.mark.parametrize(
    "table_name",
    [
        "BAD_UNBOUNDED_NUM",
        "BAD_TS9",
        "BAD_TS_TZ",
        "BAD_BLOB",
        "BAD_NCLOB",
        "BAD_BIN_FLOAT",
        "BAD_BIN_DOUBLE",
        "BAD_RAW",
        "BAD_INTERVAL",
        "BAD_NEG_SCALE",
        "BAD_SCALE_GT_PREC",
    ],
)
def test_e2e_validate_rejects_unsupported_oracle_types(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv, table_name: str
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        f'[[tables]]\nowner = "E2E_APP"\ntable_name = "{table_name}"\nmode = "full"\n',
    )
    rc, out, err = run_cli_subprocess(["--config", str(cfg), "--validate"], oracle_e2e_env)
    msg = (out + err).lower()

    assert rc == EXIT_ERROR
    assert "unsupported" in msg or "unbounded" in msg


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
    rc, out, err = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)

    assert rc == EXIT_ERROR
    assert "max_chunks" in (out + err)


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
    rc, out, err = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)

    assert rc == EXIT_DISK_FULL
    assert "free" in (out + err).lower() or "disk" in (out + err).lower()


@pytest.mark.e2e
@pytest.mark.parametrize(
    ("range_line", "expected_ids"),
    [
        ("range_start = 5\n", [5, 15]),
        ("range_end = 5\n", [1, 5]),
        ("range_start = 5\nrange_end = 5\n", [5]),
    ],
)
def test_e2e_chunked_int_range_bounds(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv, range_line: str, expected_ids: list[int]
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
        f'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 5\n{range_line}',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ORDERS")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "ORDERS")

    assert code == EXIT_OK
    assert sorted(int(r["ID"]) for r in rows) == expected_ids
    assert manifest["verification"]["db_count"] == len(expected_ids)


@pytest.mark.e2e
def test_e2e_inverted_range_returns_exit_error(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 5\n'
        "range_start = 10\nrange_end = 5\n",
    )
    rc, out, err = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)

    assert rc == EXIT_ERROR
    assert "range_start" in (out + err)


@pytest.mark.e2e
def test_e2e_date_only_range_end_normalizes_to_midnight(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
        'split_key = "CREATED_AT"\nsplit_key_type = "datetime"\nchunk_width = "1d"\n'
        'range_start = "2026-01-01"\nrange_end = "2026-01-02"\n',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ORDERS")

    assert code == EXIT_OK
    assert [int(r["ID"]) for r in rows] == [1]


@pytest.mark.e2e
@pytest.mark.parametrize(
    ("extra_toml", "expected_substr"),
    [
        (
            '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
            'split_key = "CREATED_AT"\nsplit_key_type = "datetime"\nchunk_width = "1d"\n'
            'range_start = "2026-01-01T00:00:00+09:00"\n',
            "timezone",
        ),
        (
            '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "full"\n'
            "range_start = 1\n",
            "chunked mode",
        ),
    ],
)
def test_e2e_rejects_tz_aware_range_and_full_mode_range(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv, extra_toml: str, expected_substr: str
) -> None:
    cfg = write_e2e_config(tmp_path, extra_toml)
    rc, out, err = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)

    assert rc == EXIT_ERROR
    assert expected_substr in (out + err).lower()


@pytest.mark.e2e
@pytest.mark.parametrize("chunk_width", ["12h", "30m", "3600s"])
def test_e2e_datetime_chunk_width_units(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv, chunk_width: str
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
        f'split_key = "CREATED_AT"\nsplit_key_type = "datetime"\nchunk_width = "{chunk_width}"\n'
        'range_start = "2026-01-01T00:00:00"\nrange_end = "2026-01-02T00:00:00"\n',
        options=E2EGlobalOptions(max_chunks=100),
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "ORDERS")

    assert code == EXIT_OK
    assert [int(r["ID"]) for r in rows] == [1]


@pytest.mark.e2e
def test_e2e_max_chunks_boundary_exact_vs_plus_one(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    table_toml = (
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 5\ninclude_null_chunk = false\n'
    )
    exact_cfg = write_e2e_config(
        tmp_path / "exact", table_toml, options=E2EGlobalOptions(max_chunks=3)
    )
    over_cfg = write_e2e_config(
        tmp_path / "over", table_toml, options=E2EGlobalOptions(max_chunks=2)
    )
    exact_rc = run_cli_with_env(["--config", str(exact_cfg), "--validate"], oracle_e2e_env)
    over_rc, over_out, over_err = run_cli_subprocess(
        ["--config", str(over_cfg), "--validate"], oracle_e2e_env
    )

    assert exact_rc == EXIT_OK
    assert over_rc == EXIT_ERROR
    assert "max_chunks" in (over_out + over_err)


@pytest.mark.e2e
def test_e2e_empty_table_chunked_and_all_null_without_null_chunk(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    empty_cfg = write_e2e_config(
        tmp_path / "empty",
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "EMPTY_TBL"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 10\n',
    )
    null_cfg = write_e2e_config(
        tmp_path / "null",
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ALL_NULL_TBL"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 10\ninclude_null_chunk = false\n',
    )
    empty_rc = run_cli_with_env(["--config", str(empty_cfg), "--verify-count"], oracle_e2e_env)
    null_rc = run_cli_with_env(["--config", str(null_cfg)], oracle_e2e_env)
    empty_files, _, _ = read_table_parquet_rows(
        tmp_path / "empty" / "output", "E2E_APP", "EMPTY_TBL"
    )
    null_files, _, _ = read_table_parquet_rows(
        tmp_path / "null" / "output", "E2E_APP", "ALL_NULL_TBL"
    )

    assert (empty_rc, null_rc) == (EXIT_OK, EXIT_OK)
    assert (empty_files, null_files) == ([], [])


@pytest.mark.e2e
def test_e2e_sparse_middle_empty_chunk_completes(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "SPARSE_TBL"\nmode = "chunked"\n'
        'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 10\n',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    files, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "SPARSE_TBL")
    statuses = read_sqlite_chunk_statuses(tmp_path / "state.db", "E2E_APP", "SPARSE_TBL")

    assert code == EXIT_OK
    assert len(files) == 2
    assert sorted(int(r["ID"]) for r in rows) == [1, 2, 25]
    assert statuses == {
        "c000001": ("completed", 2),
        "c000002": ("completed", 0),
        "c000003": ("completed", 1),
    }


@pytest.mark.e2e
def test_e2e_boundary_types_and_dates_preserved(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "BOUNDARY_TBL"\nmode = "full"\n',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, schema_types, rows = read_table_parquet_rows(
        tmp_path / "output", "E2E_APP", "BOUNDARY_TBL"
    )
    by_id = {int(r["ID"]): r for r in rows}

    assert code == EXIT_OK
    assert schema_types == {
        "ID": "int64",
        "NUM19": "decimal128(19, 0)",
        "FRAC38": "decimal128(38, 38)",
        "TS0": "timestamp[us]",
        "BOUND_DT": "timestamp[us]",
    }
    assert by_id[-999_999_999_999_999_999]["TS0"] == datetime(1, 1, 1, 0, 0, 0)
    assert by_id[999_999_999_999_999_999]["BOUND_DT"] == datetime(9999, 12, 31, 23, 59, 59)
    assert by_id[999_999_999_999_999_999]["FRAC38"] == Decimal("0." + "1" * 38)


@pytest.mark.e2e
def test_e2e_bc_date_rejected_with_exit_error(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "BAD_BC_DATE"\nmode = "full"\n',
    )
    rc, out, err = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)
    msg = (out + err).lower()

    assert rc == EXIT_ERROR
    assert "permanent" in msg or "year" in msg or "bc" in msg


@pytest.mark.e2e
def test_e2e_cli_version_and_multi_table_selection(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    ver_rc, ver_out, _ = run_cli_subprocess(["--version"], oracle_e2e_env)
    cfg = write_e2e_config(
        tmp_path,
        f'{ORDERS_TOML}\n{ITEMS_TOML}\n[[tables]]\nowner = "E2E_APP"\n'
        'table_name = "EMPTY_TBL"\nmode = "full"\n',
    )
    multi_rc = run_cli_with_env(
        ["--config", str(cfg), "--table", "E2E_APP.ITEMS,E2E_APP.EMPTY_TBL"],
        oracle_e2e_env,
    )
    bad_rc, bad_out, bad_err = run_cli_subprocess(
        ["--config", str(cfg), "--table", "E2E_APP.MISSING"], oracle_e2e_env
    )

    assert (ver_rc, "0.1.0" in ver_out) == (EXIT_OK, True)
    assert multi_rc == EXIT_OK
    assert (tmp_path / "output" / "_manifests" / "tables" / "E2E_APP_EMPTY_TBL.json").exists()
    assert not (tmp_path / "output" / "E2E_APP.ORDERS").exists()
    assert (bad_rc, "not defined" in (bad_out + bad_err)) == (EXIT_ERROR, True)


@pytest.mark.e2e
def test_e2e_rejects_embedded_credentials_and_missing_oracle_table(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cred_cfg = write_e2e_config(tmp_path / "cred", f'{ITEMS_TOML}password = "secret"\n')
    ora_cfg = write_e2e_config(
        tmp_path / "ora",
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "NO_SUCH_TABLE"\nmode = "full"\n',
    )
    cred_rc, cred_out, cred_err = run_cli_subprocess(["--config", str(cred_cfg)], oracle_e2e_env)
    ora_rc, ora_out, ora_err = run_cli_subprocess(["--config", str(ora_cfg)], oracle_e2e_env)

    assert cred_rc == EXIT_ERROR
    assert any(k in (cred_out + cred_err).lower() for k in ("credential", "forbidden", "password"))
    assert ora_rc == EXIT_ERROR
    assert "ORA-00942" in (ora_out + ora_err) or "does not exist" in (ora_out + ora_err).lower()


@pytest.mark.e2e
def test_e2e_parallelism_four_and_out_of_range_plus_permissions(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    ok_cfg = write_e2e_config(
        tmp_path / "ok", ITEMS_TOML, options=E2EGlobalOptions(parallelism=4)
    )
    bad_cfg = write_e2e_config(
        tmp_path / "bad", ITEMS_TOML, options=E2EGlobalOptions(parallelism=5)
    )
    ok_rc = run_cli_with_env(["--config", str(ok_cfg)], oracle_e2e_env)
    bad_rc, bad_out, bad_err = run_cli_subprocess(["--config", str(bad_cfg)], oracle_e2e_env)

    assert ok_rc == EXIT_OK
    assert file_mode_bits(tmp_path / "ok" / "state.db") == 0o600
    assert file_mode_bits(tmp_path / "ok" / "output") == 0o750
    assert bad_rc == EXIT_ERROR
    assert "parallelism" in (bad_out + bad_err)


@pytest.mark.e2e
def test_e2e_structured_logging_progress_elapsed_and_verify_count(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    log_file = tmp_path / "e2e_logging.log"
    cfg = write_e2e_config(tmp_path, ORDERS_TOML, log_file=log_file)
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    log_text = log_file.read_text(encoding="utf-8")

    assert (code, "starting table E2E_APP.ORDERS" in log_text) == (EXIT_OK, True)
    assert re.search(
        r"\[\d+/3\] chunk .+ completed: rows=\d+ files=\d+ elapsed=\d+\.\d+s",
        log_text,
    )
    assert re.search(
        r"completed table E2E_APP\.ORDERS: rows=4 skipped=0 elapsed=\d+\.\d+s manifest=",
        log_text,
    )
    assert "verify_count db_count=4 min_max_matched=True" in log_text
    assert re.search(r"completed extraction: tables=1 elapsed=\d+\.\d+s", log_text)


@pytest.mark.e2e
def test_e2e_debug_log_level_emits_expanded_oracle_sql_and_info_suppresses(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    debug_cfg = write_e2e_config(tmp_path / "dbg", ORDERS_TOML)
    info_cfg = write_e2e_config(tmp_path / "inf", ORDERS_TOML)
    dbg_rc, dbg_out, _ = run_cli_subprocess(
        ["--config", str(debug_cfg), "--log-level", "DEBUG"], oracle_e2e_env
    )
    inf_rc, inf_out, _ = run_cli_subprocess(["--config", str(info_cfg)], oracle_e2e_env)

    assert (dbg_rc, inf_rc) == (EXIT_OK, EXIT_OK)
    assert "oracle_sql" in dbg_out
    assert re.search(r"oracle_sql elapsed=\d+\.\d+s rows=\d+ sql=SELECT ", dbg_out)
    assert ":chunk_start" not in dbg_out
    assert "oracle_sql" not in inf_out


_CHUNK_SQL_LOG_RE = re.compile(
    r"oracle_sql elapsed=\d+\.\d+s rows=(\d+) sql=(SELECT .+?(WHERE .+?)) binds="
)


def _extract_chunk_read_sqls(log_output: str) -> dict[str, int]:
    """Extract chunk-read WHERE clauses and row counts from DEBUG oracle_sql log lines."""
    chunk_sqls: dict[str, int] = {}
    for line in log_output.splitlines():
        if "oracle_sql" not in line:
            continue
        match = _CHUNK_SQL_LOG_RE.search(line)
        if match is None:
            continue
        rows, where_clause = int(match.group(1)), match.group(3)
        chunk_sqls[where_clause] = rows
    return chunk_sqls


@pytest.mark.e2e
def test_e2e_debug_log_verifies_int_and_null_split_chunk_sql(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, ORDERS_TOML)
    rc, out, _ = run_cli_subprocess(["--config", str(cfg), "--log-level", "DEBUG"], oracle_e2e_env)
    chunk_sqls = _extract_chunk_read_sqls(out)

    assert rc == EXIT_OK
    assert ":chunk_start" not in out
    assert chunk_sqls == {
        'WHERE "ID" >= 1 AND "ID" < 11': 2,
        'WHERE "ID" >= 11 AND "ID" <= 15': 1,
        'WHERE "ID" IS NULL': 1,
    }


@pytest.mark.e2e
def test_e2e_debug_log_verifies_datetime_range_split_chunk_sql(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "ORDERS"\nmode = "chunked"\n'
        'split_key = "CREATED_AT"\nsplit_key_type = "datetime"\nchunk_width = "1d"\n'
        'range_start = "2026-01-01T00:00:00"\nrange_end = "2026-01-02T23:59:59"\n',
    )
    rc, out, _ = run_cli_subprocess(["--config", str(cfg), "--log-level", "DEBUG"], oracle_e2e_env)
    chunk_sqls = _extract_chunk_read_sqls(out)
    ts_format = "'YYYY-MM-DD HH24:MI:SS.FF6'"
    day1 = f"TO_TIMESTAMP('2026-01-01 08:30:00.000000', {ts_format})"
    day2 = f"TO_TIMESTAMP('2026-01-02 08:30:00.000000', {ts_format})"
    day2_end = f"TO_TIMESTAMP('2026-01-02 12:00:00.000000', {ts_format})"

    assert rc == EXIT_OK
    assert ":chunk_start" not in out
    assert chunk_sqls == {
        f'WHERE "CREATED_AT" >= {day1} AND "CREATED_AT" < {day2}': 1,
        f'WHERE "CREATED_AT" >= {day2} AND "CREATED_AT" <= {day2_end}': 1,
    }
