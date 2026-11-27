"""Unit tests for domain configuration models, credentials redaction, and TOML loader."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest

from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader
from oracle2parquet.domain.config import AppConfig, OracleCredentials, TableConfig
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
