"""Live Oracle Free E2E tests for structured table JOINs and column selection."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from oracle2parquet.adapters.inbound.cli import EXIT_ERROR, EXIT_OK
from tests.e2e.helpers import (
    E2EGlobalOptions,
    OracleE2EEnv,
    read_manifest,
    read_table_parquet_rows,
    run_cli_subprocess,
    run_cli_with_env,
    write_e2e_config,
)

_CHAINED_LEFT_JOIN_TOML = """[[tables]]
owner = "E2E_APP"
table_name = "JOIN_ORDERS"
alias = "O"
mode = "chunked"
split_key = "O.ORDER_ID"
split_key_type = "int"
chunk_width = 10
include_null_chunk = true
columns = [
  "O.ORDER_ID",
  { source = "C.NAME", alias = "CUSTOMER_NAME" },
  "T.DISCOUNT_RATE",
]

[[tables.joins]]
type = "left"
owner = "E2E_APP"
table_name = "JOIN_CUSTOMERS"
alias = "C"
on = [
  { left = "O.CUST_ID", right = "C.CUST_ID" },
  { left = "O.TENANT_ID", right = "C.TENANT_ID" },
]

[[tables.joins]]
type = "left"
owner = "E2E_APP"
table_name = "JOIN_TIERS"
alias = "T"
on = [{ left = "C.TIER_CODE", right = "T.TIER_CODE" }]
"""

_INNER_UNPROJECTED_KEY_TOML = """[[tables]]
owner = "E2E_APP"
table_name = "JOIN_ORDERS"
alias = "O"
mode = "chunked"
split_key = "O.ORDER_ID"
split_key_type = "int"
chunk_width = 10
range_start = 1
range_end = 15
columns = [{ source = "C.NAME", alias = "CUSTOMER_NAME" }, "O.AMOUNT"]

[[tables.joins]]
type = "inner"
owner = "E2E_APP"
table_name = "JOIN_CUSTOMERS"
alias = "C"
on = [
  { left = "O.CUST_ID", right = "C.CUST_ID" },
  { left = "O.TENANT_ID", right = "C.TENANT_ID" },
]
"""

_ONE_TO_MANY_TOML = """[[tables]]
owner = "E2E_APP"
table_name = "JOIN_ORDERS"
alias = "O"
mode = "chunked"
split_key = "O.ORDER_ID"
split_key_type = "int"
chunk_width = 10
columns = ["O.ORDER_ID", "I.SKU"]

[[tables.joins]]
type = "inner"
owner = "E2E_APP"
table_name = "JOIN_ORDER_ITEMS"
alias = "I"
on = [{ left = "O.ORDER_ID", right = "I.ORDER_ID" }]
"""


@pytest.mark.e2e
def test_e2e_column_selection_with_alias_and_unprojected_clob(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(
        tmp_path,
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "JOIN_ORDERS"\nmode = "full"\n'
        'columns = ["ORDER_ID", { source = "AMOUNT", alias = "ORDER_AMOUNT" }]\n',
    )
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, schema_types, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "JOIN_ORDERS")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "JOIN_ORDERS")

    assert code == EXIT_OK
    assert schema_types == {"ORDER_ID": "int64", "ORDER_AMOUNT": "decimal128(12, 2)"}
    assert (len(rows), manifest["verification"]["db_count"]) == (5, 5)


@pytest.mark.e2e
def test_e2e_chained_left_join_multi_key_chunked_with_null_and_verify_count(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, _CHAINED_LEFT_JOIN_TOML)
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "JOIN_ORDERS")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "JOIN_ORDERS")
    by_id = {r["ORDER_ID"]: r for r in rows}

    assert code == EXIT_OK
    assert (len(rows), manifest["verification"]["db_count"]) == (5, 5)
    assert (by_id[12]["CUSTOMER_NAME"], by_id[12]["DISCOUNT_RATE"]) == (None, None)
    assert by_id[15]["CUSTOMER_NAME"] == "Charlie"
    assert (by_id[None]["CUSTOMER_NAME"], by_id[None]["DISCOUNT_RATE"]) == (
        "Alice",
        Decimal("15.50"),
    )


@pytest.mark.e2e
def test_e2e_inner_join_chunked_with_range_and_unprojected_split_key(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, _INNER_UNPROJECTED_KEY_TOML)
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, schema_types, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "JOIN_ORDERS")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "JOIN_ORDERS")

    assert code == EXIT_OK
    assert schema_types == {"CUSTOMER_NAME": "string", "AMOUNT": "decimal128(12, 2)"}
    assert sorted(r["CUSTOMER_NAME"] for r in rows) == ["Alice", "Bob", "Charlie"]
    assert manifest["verification"]["db_count"] == 3
    assert manifest["verification"]["min_max_matched"] is True


@pytest.mark.e2e
def test_e2e_one_to_many_inner_join_verify_count_matches_expanded_rows(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    cfg = write_e2e_config(tmp_path, _ONE_TO_MANY_TOML)
    code = run_cli_with_env(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "JOIN_ORDERS")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "JOIN_ORDERS")

    assert code == EXIT_OK
    assert sorted(r["SKU"] for r in rows) == ["SKU-A", "SKU-B", "SKU-C"]
    assert (len(rows), manifest["verification"]["db_count"]) == (3, 3)
    assert manifest["verification"]["min_max_matched"] is True


@pytest.mark.e2e
def test_e2e_join_validate_rejects_unknown_column_and_selected_clob(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    join_part = (
        '[[tables.joins]]\ntype = "inner"\nowner = "E2E_APP"\ntable_name = "JOIN_CUSTOMERS"\n'
        'alias = "C"\non = [{ left = "O.CUST_ID", right = "C.CUST_ID" }]\n'
    )
    bad_col_cfg = write_e2e_config(
        tmp_path / "missing_col",
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "JOIN_ORDERS"\nalias = "O"\n'
        f'columns = ["C.NO_SUCH_COL"]\n{join_part}',
    )
    bad_clob_cfg = write_e2e_config(
        tmp_path / "clob_col",
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "JOIN_ORDERS"\nalias = "O"\n'
        'columns = ["T.NOTES"]\n[[tables.joins]]\ntype = "inner"\nowner = "E2E_APP"\n'
        'table_name = "JOIN_TIERS"\nalias = "T"\n'
        'on = [{ left = "O.ORDER_ID", right = "T.TIER_CODE" }]\n',
    )
    rc1, out1, err1 = run_cli_subprocess(
        ["--config", str(bad_col_cfg), "--validate"], oracle_e2e_env
    )
    rc2, out2, err2 = run_cli_subprocess(
        ["--config", str(bad_clob_cfg), "--validate"], oracle_e2e_env
    )

    assert (rc1, rc2) == (EXIT_ERROR, EXIT_ERROR)
    assert "not found" in (out1 + err1)
    assert "unsupported Oracle type" in (out2 + err2)


@pytest.mark.e2e
def test_e2e_join_resume_detects_columns_and_joins_config_hash_mismatch(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    log_file = tmp_path / "hash.log"
    base_toml = (
        '[[tables]]\nowner = "E2E_APP"\ntable_name = "JOIN_ORDERS"\nalias = "O"\n'
        'columns = ["O.ORDER_ID", "C.NAME"]\n'
        '[[tables.joins]]\ntype = "left"\nowner = "E2E_APP"\ntable_name = "JOIN_CUSTOMERS"\n'
        'alias = "C"\non = [{ left = "O.CUST_ID", right = "C.CUST_ID" }, '
        '{ left = "O.TENANT_ID", right = "C.TENANT_ID" }]\n'
    )
    cfg = write_e2e_config(tmp_path, base_toml, log_file=log_file, options=E2EGlobalOptions())
    assert run_cli_with_env(["--config", str(cfg)], oracle_e2e_env) == EXIT_OK

    write_e2e_config(
        tmp_path, base_toml.replace('"C.NAME"', '"O.AMOUNT"'), log_file=log_file
    )
    rc_cols = run_cli_with_env(["--config", str(cfg), "--validate"], oracle_e2e_env)

    write_e2e_config(
        tmp_path, base_toml.replace('type = "left"', 'type = "inner"'), log_file=log_file
    )
    rc_join = run_cli_with_env(["--config", str(cfg), "--validate"], oracle_e2e_env)

    assert (rc_cols, rc_join) == (EXIT_ERROR, EXIT_ERROR)
    assert "config hash mismatch" in log_file.read_text(encoding="utf-8")
