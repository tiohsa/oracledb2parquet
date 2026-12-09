"""Unit tests for domain configuration models, credentials redaction, and TOML loader."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest

from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader
from oracle2parquet.domain.config import (
    AppConfig,
    ColumnSelection,
    ExtractionMode,
    JoinCondition,
    JoinConfig,
    JoinType,
    LogLevel,
    OracleCredentials,
    TableConfig,
)
from oracle2parquet.domain.errors import ConfigurationError


def test_loads_valid_toml_config_with_global_and_tables(tmp_path: Path) -> None:
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        """
[global]
output_dir = "/tmp/out"
state_db_path = "/tmp/state.db"
parallelism = 2
max_chunks = 500
log_level = "debug"

[[tables]]
owner = "app"
table_name = "orders"
mode = "chunked"
split_key = "created_at"
split_key_type = "datetime"
chunk_width = "1d"
include_null_chunk = true
fetch_size = 5000

[[tables]]
owner = "app"
table_name = "master_codes"
mode = "full"
enabled = false
""",
        encoding="utf-8",
    )

    cfg = TomlConfigLoader().load_app_config(config_file)

    assert cfg.parallelism == 2
    assert cfg.log_level == "DEBUG"
    assert len(cfg.tables) == 2
    assert cfg.tables[0].chunk_width == timedelta(days=1)
    assert cfg.effective_fetch_size(cfg.tables[0]) == 5000


def test_credentials_redact_password_in_repr_and_str() -> None:
    secret = "SuperSecret!Pass#99"
    loader = TomlConfigLoader(
        env={"ORACLE_USER": "extract_ro", "ORACLE_PASSWORD": secret, "ORACLE_DSN": "db:1521/orcl"}
    )

    creds = loader.load_credentials()

    assert creds.user == "extract_ro"
    assert secret not in repr(creds)
    assert secret not in str(creds)
    assert "[REDACTED]" in repr(creds)


@pytest.mark.parametrize(
    "toml_body",
    [
        'ORACLE_PASSWORD = "leak"\n',
        '[global]\npassword = "leak"\n',
        '[credentials]\noracle_user = "u"\n',
        '[[tables]]\nowner = "a"\ntable_name = "b"\ndsn = "host/svc"\n',
    ],
)
def test_rejects_credentials_embedded_in_toml(tmp_path: Path, toml_body: str) -> None:
    config_file = tmp_path / "bad.toml"
    config_file.write_text(toml_body, encoding="utf-8")

    with pytest.raises(ConfigurationError, match="credentials must not be stored in TOML"):
        TomlConfigLoader().load_app_config(config_file)


def test_rejects_missing_environment_credentials() -> None:
    loader = TomlConfigLoader(env={"ORACLE_USER": "extract_ro"})

    with pytest.raises(ConfigurationError, match="missing required environment variable"):
        loader.load_credentials()


@pytest.mark.parametrize("parallelism", [0, 5])
def test_rejects_out_of_range_parallelism(parallelism: int) -> None:
    with pytest.raises(ConfigurationError, match="parallelism must be between 1 and 4"):
        AppConfig(parallelism=parallelism)


def test_rejects_duplicate_table_entries() -> None:
    t1 = TableConfig(owner="app", table_name="orders")
    t2 = TableConfig(owner="APP", table_name="ORDERS")

    with pytest.raises(ConfigurationError, match="duplicate table configuration"):
        AppConfig(tables=(t1, t2))


def test_rejects_chunked_table_without_split_key() -> None:
    with pytest.raises(ConfigurationError, match="chunked mode requires split_key"):
        TableConfig(owner="app", table_name="orders", mode="chunked")


def test_rejects_empty_password_in_credentials() -> None:
    with pytest.raises(ConfigurationError, match="ORACLE_PASSWORD must not be empty"):
        OracleCredentials(user="ro", password="", dsn="host:1521/orcl")


def test_accepts_valid_int_range_and_open_ended_bounds() -> None:
    bounded = TableConfig(
        owner="app",
        table_name="orders",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=100,
        range_start=10,
        range_end=10,
    )
    start_only = TableConfig(
        owner="app",
        table_name="orders",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=100,
        range_start=10,
    )
    end_only = TableConfig(
        owner="app",
        table_name="orders",
        mode="chunked",
        split_key="id",
        split_key_type="int",
        chunk_width=100,
        range_end=500,
    )

    assert bounded.range_start == 10
    assert bounded.range_end == 10
    assert start_only.range_end is None
    assert end_only.range_start is None


def test_accepts_valid_datetime_range_and_normalizes_date() -> None:
    from_dates = TableConfig(
        owner="app",
        table_name="orders",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(days=1),
        range_start=cast(datetime, date(2026, 1, 1)),
        range_end=cast(datetime, date(2026, 1, 31)),
    )

    assert from_dates.range_start == datetime(2026, 1, 1, 0, 0, 0)
    assert from_dates.range_end == datetime(2026, 1, 31, 0, 0, 0)


@pytest.mark.parametrize(
    ("range_start", "range_end"),
    [(1, None), (None, 10), (1, 10)],
)
def test_rejects_range_bounds_in_full_mode(
    range_start: int | None, range_end: int | None
) -> None:
    with pytest.raises(ConfigurationError, match="range_start/range_end requires chunked mode"):
        TableConfig(
            owner="app",
            table_name="orders",
            mode="full",
            range_start=range_start,
            range_end=range_end,
        )


@pytest.mark.parametrize("bad_value", [True, False, datetime(2026, 1, 1)])
def test_rejects_non_int_range_for_int_split_key(bad_value: object) -> None:
    with pytest.raises(ConfigurationError, match="int split_key requires integer"):
        TableConfig(
            owner="app",
            table_name="orders",
            mode="chunked",
            split_key="id",
            split_key_type="int",
            chunk_width=100,
            range_start=cast(int, bad_value),
        )


def test_rejects_inverted_int_range() -> None:
    msg = "range_start must be less than or equal to range_end"
    with pytest.raises(ConfigurationError, match=msg):
        TableConfig(
            owner="app",
            table_name="orders",
            mode="chunked",
            split_key="id",
            split_key_type="int",
            chunk_width=100,
            range_start=200,
            range_end=100,
        )


def test_rejects_timezone_aware_datetime_range() -> None:
    with pytest.raises(ConfigurationError, match="must be a naive datetime"):
        TableConfig(
            owner="app",
            table_name="orders",
            mode="chunked",
            split_key="created_at",
            split_key_type="datetime",
            chunk_width=timedelta(days=1),
            range_start=datetime(2026, 1, 1, tzinfo=UTC),
        )


def test_rejects_non_datetime_range_for_datetime_split_key() -> None:
    with pytest.raises(ConfigurationError, match="datetime split_key requires datetime"):
        TableConfig(
            owner="app",
            table_name="orders",
            mode="chunked",
            split_key="created_at",
            split_key_type="datetime",
            chunk_width=timedelta(days=1),
            range_end=123,
        )


def test_rejects_inverted_datetime_range() -> None:
    msg = "range_start must be less than or equal to range_end"
    with pytest.raises(ConfigurationError, match=msg):
        TableConfig(
            owner="app",
            table_name="orders",
            mode="chunked",
            split_key="created_at",
            split_key_type="datetime",
            chunk_width=timedelta(days=1),
            range_start=datetime(2026, 2, 1),
            range_end=datetime(2026, 1, 1),
        )


def test_rejects_blank_user_and_dsn_in_credentials() -> None:
    with pytest.raises(ConfigurationError, match="ORACLE_USER must not be empty"):
        OracleCredentials(user="   ", password="pw", dsn="host:1521/orcl")
    with pytest.raises(ConfigurationError, match="ORACLE_DSN must not be empty"):
        OracleCredentials(user="ro", password="pw", dsn="   ")


def test_rejects_invalid_table_config_modes_and_blank_split_key() -> None:
    with pytest.raises(ConfigurationError, match="split_key cannot be blank"):
        TableConfig(owner="app", table_name="orders", mode="full", split_key="   ")
    with pytest.raises(ConfigurationError, match="invalid mode"):
        TableConfig(owner="app", table_name="orders", mode=cast(ExtractionMode, "incremental"))
    with pytest.raises(ConfigurationError, match="include_null_chunk requires chunked mode"):
        TableConfig(owner="app", table_name="orders", mode="full", include_null_chunk=True)
    with pytest.raises(ConfigurationError, match="chunked mode requires split_key_type"):
        TableConfig(owner="app", table_name="orders", mode="chunked", split_key="id")


@pytest.mark.parametrize(
    ("bad_width", "match_pattern"),
    [
        (0, "chunk_width must be positive"),
        (-5, "chunk_width must be positive"),
        (True, "int split_key requires integer chunk_width"),
        ("10", "int split_key requires integer chunk_width"),
    ],
)
def test_rejects_invalid_int_chunk_width(bad_width: object, match_pattern: str) -> None:
    with pytest.raises(ConfigurationError, match=match_pattern):
        TableConfig(
            owner="app",
            table_name="orders",
            mode="chunked",
            split_key="id",
            split_key_type="int",
            chunk_width=cast(int, bad_width),
        )


@pytest.mark.parametrize("bad_width", [timedelta(0), timedelta(seconds=-1), 10])
def test_rejects_invalid_datetime_chunk_width(bad_width: object) -> None:
    with pytest.raises(ConfigurationError, match="datetime split_key requires positive timedelta"):
        TableConfig(
            owner="app",
            table_name="orders",
            mode="chunked",
            split_key="created_at",
            split_key_type="datetime",
            chunk_width=cast(timedelta, bad_width),
        )


@pytest.mark.parametrize("bad_override", [0, -1, True])
def test_rejects_non_positive_or_bool_table_overrides(bad_override: int) -> None:
    with pytest.raises(ConfigurationError, match="fetch_size must be a positive integer"):
        TableConfig(owner="app", table_name="orders", fetch_size=bad_override)
    with pytest.raises(ConfigurationError, match="batch_rows must be a positive integer"):
        TableConfig(owner="app", table_name="orders", batch_rows=bad_override)


@pytest.mark.parametrize("parallelism", [1, 4])
def test_accepts_parallelism_boundaries_and_global_fallbacks(parallelism: int) -> None:
    table = TableConfig(owner="app", table_name="orders")
    cfg = AppConfig(parallelism=parallelism, fetch_size=2500, batch_rows=50000, tables=(table,))

    assert cfg.parallelism == parallelism
    assert cfg.effective_fetch_size(table) == 2500
    assert cfg.effective_batch_rows(table) == 50000


def test_app_config_rejects_bool_and_non_positive_thresholds() -> None:
    with pytest.raises(ConfigurationError, match="parallelism must be between 1 and 4"):
        AppConfig(parallelism=cast(int, True))
    with pytest.raises(ConfigurationError, match="max_chunks must be a positive integer"):
        AppConfig(max_chunks=0)
    with pytest.raises(ConfigurationError, match="max_chunks must be a positive integer"):
        AppConfig(max_chunks=cast(int, False))
    with pytest.raises(ConfigurationError, match="disk_free_threshold_bytes must be non-negative"):
        AppConfig(disk_free_threshold_bytes=-1)
    with pytest.raises(ConfigurationError, match="unsupported log_level"):
        AppConfig(log_level=cast(LogLevel, "TRACE"))


def test_app_config_accepts_zero_non_negative_thresholds() -> None:
    cfg = AppConfig(disk_free_threshold_bytes=0, max_retries=0, retry_backoff_seconds=0.0)

    assert cfg.disk_free_threshold_bytes == 0
    assert cfg.max_retries == 0
    assert cfg.retry_backoff_seconds == 0.0
    with pytest.raises(ConfigurationError, match="retry_backoff_seconds must be non-negative"):
        AppConfig(retry_backoff_seconds=-0.1)


def test_accepts_one_sided_and_equal_datetime_ranges() -> None:
    dt = datetime(2026, 3, 1, 12, 0, 0)
    equal = TableConfig(
        owner="app",
        table_name="orders",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(hours=1),
        range_start=dt,
        range_end=dt,
    )
    start_only = TableConfig(
        owner="app",
        table_name="orders",
        mode="chunked",
        split_key="created_at",
        split_key_type="datetime",
        chunk_width=timedelta(hours=1),
        range_start=dt,
    )

    assert equal.range_start == dt
    assert equal.range_end == dt
    assert start_only.range_end is None


def test_table_config_normalizes_joins_columns_and_qualified_split_key() -> None:
    join = JoinConfig(
        join_type="left",
        owner="app",
        table_name="customers",
        alias="c",
        on=(JoinCondition("o", "cust_id", "c", "id"),),
    )
    table = TableConfig(
        owner="app",
        table_name="orders",
        alias="o",
        mode="chunked",
        split_key="o.order_id",
        split_key_type="int",
        chunk_width=100,
        joins=(join,),
        columns=(
            ColumnSelection("o", "order_id", "order_id"),
            ColumnSelection("c", "name", "customer_name"),
        ),
    )

    assert table.effective_alias == "O"
    assert table.split_key == "ORDER_ID"
    assert table.joins[0].identifier.qualified_name == "APP.CUSTOMERS"
    assert table.columns[1].output_name == "CUSTOMER_NAME"


def test_join_config_rejects_invalid_type_empty_on_and_mismatched_right_alias() -> None:
    cond = JoinCondition("o", "cust_id", "c", "id")
    with pytest.raises(ConfigurationError, match="unsupported join type"):
        JoinConfig(cast(JoinType, "outer"), "app", "customers", "c", (cond,))
    with pytest.raises(ConfigurationError, match="requires at least one ON condition"):
        JoinConfig("inner", "app", "customers", "c", ())
    with pytest.raises(ConfigurationError, match="right_alias must match join alias"):
        JoinConfig("inner", "app", "customers", "x", (cond,))


def test_table_config_rejects_duplicate_alias_and_forward_reference() -> None:
    dup_join = JoinConfig("inner", "app", "t2", "o", (JoinCondition("o", "id", "o", "id"),))
    with pytest.raises(ConfigurationError, match="duplicate table alias"):
        TableConfig(owner="app", table_name="orders", alias="o", joins=(dup_join,))

    fwd_join = JoinConfig("inner", "app", "t2", "b", (JoinCondition("c", "id", "b", "id"),))
    with pytest.raises(ConfigurationError, match="undefined or forward alias"):
        TableConfig(owner="app", table_name="orders", alias="o", joins=(fwd_join,))


def test_table_config_rejects_bad_columns_and_qualified_split_key() -> None:
    with pytest.raises(ConfigurationError, match="undefined alias 'X'"):
        TableConfig(
            owner="app",
            table_name="orders",
            columns=(ColumnSelection("x", "id", "id"),),
        )
    with pytest.raises(ConfigurationError, match="duplicate output column name 'ID'"):
        TableConfig(
            owner="app",
            table_name="orders",
            columns=(ColumnSelection(None, "a", "id"), ColumnSelection(None, "b", "id")),
        )
    with pytest.raises(ConfigurationError, match="invalid qualified split_key"):
        TableConfig(
            owner="app", table_name="orders", mode="chunked",
            split_key="a.b.c", split_key_type="int", chunk_width=10,
        )
    with pytest.raises(ConfigurationError, match="must reference main table alias"):
        TableConfig(
            owner="app", table_name="orders", alias="o", mode="chunked",
            split_key="c.id", split_key_type="int", chunk_width=10,
        )


def test_app_config_defaults_and_disabled_log_rotation() -> None:
    default_cfg = AppConfig()
    disabled_cfg = AppConfig(log_max_bytes=0, log_backup_count=0)

    assert default_cfg.log_max_bytes == 52_428_800
    assert default_cfg.log_backup_count == 5
    assert disabled_cfg.log_max_bytes == 0
    assert disabled_cfg.log_backup_count == 0


@pytest.mark.parametrize(
    ("log_max_bytes", "log_backup_count", "expected_match"),
    [
        (-1, 5, "log_max_bytes must be non-negative"),
        (True, 5, "log_max_bytes must be non-negative"),
        (52_428_800, -1, "log_backup_count must be non-negative"),
        (52_428_800, False, "log_backup_count must be non-negative"),
        (1024, 0, "log_backup_count must be at least 1 when log_max_bytes > 0"),
    ],
)
def test_app_config_rejects_invalid_log_rotation_settings(
    log_max_bytes: int, log_backup_count: int, expected_match: str
) -> None:
    with pytest.raises(ConfigurationError, match=expected_match):
        AppConfig(log_max_bytes=log_max_bytes, log_backup_count=log_backup_count)
