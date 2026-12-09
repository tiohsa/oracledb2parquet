"""Behavior tests for TomlConfigLoader TOML parsing and environment credentials."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import pytest

from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader
from oracle2parquet.domain.errors import ConfigurationError

_BASE_TABLE = '[[tables]]\nowner = "APP"\ntable_name = "ORDERS"\n'


def _write_toml(tmp_path: Path, body: str, name: str = "config.toml") -> Path:
    path = tmp_path / name
    path.write_text(body, encoding="utf-8")
    return path


def test_load_credentials_reads_explicit_env_mapping() -> None:
    loader = TomlConfigLoader(
        env={"ORACLE_USER": "ro", "ORACLE_PASSWORD": "pw", "ORACLE_DSN": "db:1521/orcl"}
    )
    creds = loader.load_credentials()
    assert (creds.user, creds.password, creds.dsn) == ("ro", "pw", "db:1521/orcl")


def test_load_credentials_falls_back_to_os_environ(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORACLE_USER", "env_user")
    monkeypatch.setenv("ORACLE_PASSWORD", "env_pw")
    monkeypatch.setenv("ORACLE_DSN", "env_host:1521/orcl")

    creds = TomlConfigLoader().load_credentials()
    assert (creds.user, creds.password, creds.dsn) == ("env_user", "env_pw", "env_host:1521/orcl")


@pytest.mark.parametrize(
    ("env", "expected_missing"),
    [
        ({}, "ORACLE_USER, ORACLE_PASSWORD, ORACLE_DSN"),
        ({"ORACLE_USER": "ro", "ORACLE_PASSWORD": "", "ORACLE_DSN": "db"}, "ORACLE_PASSWORD"),
    ],
)
def test_load_credentials_rejects_missing_or_empty_vars(
    env: dict[str, str], expected_missing: str
) -> None:
    loader = TomlConfigLoader(env=env)
    with pytest.raises(ConfigurationError, match=expected_missing):
        loader.load_credentials()


@pytest.mark.parametrize(
    "toml_body",
    [
        f'oracle_password = "secret"\n{_BASE_TABLE}',
        f'[global]\npassword = "secret"\n{_BASE_TABLE}',
        f'{_BASE_TABLE}credentials = "secret"\n',
    ],
)
def test_rejects_embedded_credentials_in_toml(tmp_path: Path, toml_body: str) -> None:
    cfg_path = _write_toml(tmp_path, toml_body)
    with pytest.raises(ConfigurationError, match="credentials must not be stored in TOML config"):
        TomlConfigLoader().load_app_config(cfg_path)


@pytest.mark.parametrize(
    ("toml_body", "expected_match"),
    [
        (f'[extra]\nfoo = 1\n{_BASE_TABLE}', "unknown top-level config keys"),
        (f'[global]\nunknown_opt = 1\n{_BASE_TABLE}', r"unknown \[global\] config keys"),
        (f'{_BASE_TABLE}unknown_table_opt = 1\n', "unknown table config keys"),
    ],
)
def test_rejects_unknown_keys_at_all_sections(
    tmp_path: Path, toml_body: str, expected_match: str
) -> None:
    cfg_path = _write_toml(tmp_path, toml_body)
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)


def test_rejects_missing_config_file(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.toml"
    with pytest.raises(ConfigurationError, match="failed to read config file"):
        TomlConfigLoader().load_app_config(missing)


def test_rejects_malformed_toml_syntax(tmp_path: Path) -> None:
    cfg_path = _write_toml(tmp_path, "[global\nbroken = ")
    with pytest.raises(ConfigurationError, match="invalid TOML in"):
        TomlConfigLoader().load_app_config(cfg_path)


@pytest.mark.parametrize(
    ("raw_width", "expected"),
    [
        ('"6h"', timedelta(hours=6)),
        ('"30m"', timedelta(minutes=30)),
        ('"45s"', timedelta(seconds=45)),
        ("120", timedelta(seconds=120)),
    ],
)
def test_parses_datetime_chunk_width_units(
    tmp_path: Path, raw_width: str, expected: timedelta
) -> None:
    cfg_path = _write_toml(
        tmp_path,
        f'{_BASE_TABLE}mode = "chunked"\nsplit_key = "TS"\n'
        f'split_key_type = "datetime"\nchunk_width = {raw_width}\n',
    )
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert cfg.tables[0].chunk_width == expected


@pytest.mark.parametrize(
    ("table_extra", "expected_match"),
    [
        (
            'mode = "chunked"\nsplit_key = "TS"\nsplit_key_type = "datetime"\nchunk_width = true\n',
            "datetime chunk_width must be a duration string or integer seconds",
        ),
        (
            'mode = "chunked"\nsplit_key = "ID"\nsplit_key_type = "int"\nchunk_width = true\n',
            "int chunk_width must be an integer",
        ),
        (
            'mode = "chunked"\nsplit_key = "TS"\nsplit_key_type = "datetime"\n'
            'chunk_width = "1d"\nrange_start = "not-a-date"\n',
            "invalid ISO-8601 datetime for range_start",
        ),
    ],
)
def test_rejects_invalid_chunk_width_and_iso_datetime(
    tmp_path: Path, table_extra: str, expected_match: str
) -> None:
    cfg_path = _write_toml(tmp_path, f"{_BASE_TABLE}{table_extra}")
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)


def test_parses_range_end_only_for_int_split_key(tmp_path: Path) -> None:
    cfg_path = _write_toml(
        tmp_path,
        f'{_BASE_TABLE}mode = "chunked"\nsplit_key = "ID"\n'
        'split_key_type = "int"\nchunk_width = 10\nrange_end = 100\n',
    )
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert cfg.tables[0].range_start is None
    assert cfg.tables[0].range_end == 100


def test_parses_valid_log_level_and_log_file(tmp_path: Path) -> None:
    cfg_path = _write_toml(
        tmp_path,
        f'[global]\nlog_level = " warn "\nlog_file = "logs/run.log"\n{_BASE_TABLE}',
    )
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert cfg.log_level == "WARN"
    assert cfg.log_file == Path("logs/run.log")


@pytest.mark.parametrize(
    ("global_extra", "expected_match"),
    [
        ('log_level = "TRACE"\n', "unsupported log_level"),
        ("log_level = 123\n", "log_level must be a string"),
        ("log_file = 123\n", "log_file must be a path string"),
    ],
)
def test_rejects_invalid_log_settings(
    tmp_path: Path, global_extra: str, expected_match: str
) -> None:
    cfg_path = _write_toml(tmp_path, f"[global]\n{global_extra}{_BASE_TABLE}")
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)


def test_parses_datetime_range_end_boundary(tmp_path: Path) -> None:
    cfg_path = _write_toml(
        tmp_path,
        f'{_BASE_TABLE}mode = "chunked"\nsplit_key = "TS"\n'
        'split_key_type = "datetime"\nchunk_width = "1d"\nrange_end = "2026-03-01T00:00:00"\n',
    )
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert cfg.tables[0].range_start is None
    assert cfg.tables[0].range_end == datetime(2026, 3, 1, 0, 0, 0)


def test_parses_columns_and_joins_from_toml(tmp_path: Path) -> None:
    cfg_path = _write_toml(
        tmp_path,
        """
[[tables]]
owner = "app"
table_name = "orders"
alias = "o"
columns = [
  "o.order_id",
  { source = "c.name", alias = "customer_name" },
  "status",
]

[[tables.joins]]
type = "LEFT"
owner = "app"
table_name = "customers"
alias = "c"
on = [
  { left = "o.cust_id", right = "c.id" },
  { left = "o.tenant_id", right = "c.tenant_id" },
]
""",
    )
    table = TomlConfigLoader().load_app_config(cfg_path).tables[0]

    assert table.effective_alias == "O"
    assert [c.output_name for c in table.columns] == ["ORDER_ID", "CUSTOMER_NAME", "STATUS"]
    assert table.columns[1].source_alias == "C"
    assert table.joins[0].join_type == "left"
    assert len(table.joins[0].on) == 2


@pytest.mark.parametrize(
    ("extra_toml", "expected_match"),
    [
        ("alias = 123\n", "table alias must be a string"),
        ("columns = []\n", "columns must be a non-empty list"),
        ("columns = [123]\n", "must be a string or TOML table"),
        ('columns = ["a.b.c"]\n', "must be in 'ALIAS.COLUMN'"),
        ('columns = [{ source = "id", alias = 1 }]\n', "column.alias must be a string"),
        ('columns = [{ source = "id", extra = "x" }]\n', "unknown column config keys"),
        ('joins = "bad"\n', "joins must be a list"),
        ("joins = [1]\n", "each joins entry must be a TOML table"),
        ('joins = [{ type = "cross", owner = "a", table_name = "b", alias = "b", on = [] }]\n',
         "invalid join type"),
        ('joins = [{ type = "inner", owner = 1, table_name = "b", alias = "b", on = [] }]\n',
         "requires string 'owner', 'table_name', and 'alias'"),
        ('joins = [{ type = "inner", owner = "a", table_name = "b", alias = "b", on = [] }]\n',
         "join.on must be a non-empty list"),
        ('joins = [{ type = "inner", owner = "a", table_name = "b", alias = "b", on = [1] }]\n',
         "each join.on entry must be a TOML table"),
        (
            'joins = [{ type = "inner", owner = "a", table_name = "b", alias = "b", '
            'on = [{ left = "id", right = "b.id" }] }]\n',
            "must be in 'ALIAS.COLUMN'",
        ),
    ],
)
def test_rejects_malformed_columns_and_joins_in_toml(
    tmp_path: Path, extra_toml: str, expected_match: str
) -> None:
    cfg_path = _write_toml(tmp_path, f"{_BASE_TABLE}{extra_toml}")
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)


@pytest.mark.parametrize(
    ("global_extra", "expected_max_bytes", "expected_backup_count"),
    [
        ("", 52_428_800, 5),
        ("log_max_bytes = 2048\nlog_backup_count = 3\n", 2048, 3),
        ("log_max_bytes = 0\nlog_backup_count = 0\n", 0, 0),
    ],
)
def test_parses_log_rotation_settings_from_toml(
    tmp_path: Path,
    global_extra: str,
    expected_max_bytes: int,
    expected_backup_count: int,
) -> None:
    cfg_path = _write_toml(tmp_path, f"[global]\n{global_extra}{_BASE_TABLE}")
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert cfg.log_max_bytes == expected_max_bytes
    assert cfg.log_backup_count == expected_backup_count


@pytest.mark.parametrize(
    ("global_extra", "expected_match"),
    [
        ("log_max_bytes = -1\n", "log_max_bytes must be non-negative"),
        ("log_max_bytes = true\n", "log_max_bytes must be an integer or byte size string"),
        ('log_max_bytes = "10PB"\n', "invalid log_max_bytes"),
        ("log_backup_count = -1\n", "log_backup_count must be non-negative"),
        (
            "log_max_bytes = 1024\nlog_backup_count = 0\n",
            "log_backup_count must be at least 1 when log_max_bytes > 0",
        ),
    ],
)
def test_rejects_invalid_log_rotation_settings_in_toml(
    tmp_path: Path, global_extra: str, expected_match: str
) -> None:
    cfg_path = _write_toml(tmp_path, f"[global]\n{global_extra}{_BASE_TABLE}")
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)


@pytest.mark.parametrize(
    ("field", "raw_value", "expected"),
    [
        ("max_batch_bytes", '"512B"', 512),
        ("max_batch_bytes", '"64K"', 64 * 1024),
        ("max_batch_bytes", '"64KB"', 64 * 1024),
        ("max_batch_bytes", '"64KiB"', 64 * 1024),
        ("max_part_bytes", '"10MB"', 10 * 1024 * 1024),
        ("max_part_bytes", '" 10 mb "', 10 * 1024 * 1024),
        ("max_part_bytes", '"200MiB"', 200 * 1024 * 1024),
        ("max_part_bytes", '"1.2MB"', 1_258_291),
        ("disk_free_threshold_bytes", '"1.5G"', 1_610_612_736),
        ("disk_free_threshold_bytes", '"50GB"', 50 * 1024**3),
        ("disk_free_threshold_bytes", '"50 GiB"', 50 * 1024**3),
        ("disk_free_threshold_bytes", '"1T"', 1024**4),
        ("disk_free_threshold_bytes", '"1TB"', 1024**4),
        ("disk_free_threshold_bytes", '"1TiB"', 1024**4),
        ("log_max_bytes", '"10m"', 10 * 1024 * 1024),
        ("log_max_bytes", '"0MB"', 0),
        ("disk_free_threshold_bytes", '"0B"', 0),
    ],
)
def test_parses_global_byte_size_units_from_toml(
    tmp_path: Path, field: str, raw_value: str, expected: int
) -> None:
    extra = "log_backup_count = 0\n" if field == "log_max_bytes" and expected == 0 else ""
    cfg_path = _write_toml(tmp_path, f"[global]\n{field} = {raw_value}\n{extra}{_BASE_TABLE}")
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert getattr(cfg, field) == expected


@pytest.mark.parametrize(
    ("field", "raw_value", "expected"),
    [
        ("fetch_size", '"10K"', 10_000),
        ("batch_rows", '"0.5 k"', 500),
        ("max_part_rows", '"1.5M"', 1_500_000),
        ("max_chunks", '"1G"', 1_000_000_000),
    ],
)
def test_parses_global_count_units_from_toml(
    tmp_path: Path, field: str, raw_value: str, expected: int
) -> None:
    cfg_path = _write_toml(tmp_path, f"[global]\n{field} = {raw_value}\n{_BASE_TABLE}")
    cfg = TomlConfigLoader().load_app_config(cfg_path)
    assert getattr(cfg, field) == expected


def test_parses_table_count_units_and_matches_integer_chunk_width(tmp_path: Path) -> None:
    unit_cfg = TomlConfigLoader().load_app_config(
        _write_toml(
            tmp_path,
            f'{_BASE_TABLE}mode = "chunked"\nsplit_key = "ID"\n'
            'split_key_type = "int"\nchunk_width = "100K"\n'
            'fetch_size = "5K"\nbatch_rows = "1.5M"\n',
            name="unit.toml",
        )
    )
    int_cfg = TomlConfigLoader().load_app_config(
        _write_toml(
            tmp_path,
            f'{_BASE_TABLE}mode = "chunked"\nsplit_key = "ID"\n'
            'split_key_type = "int"\nchunk_width = 100000\n'
            'fetch_size = 5000\nbatch_rows = 1500000\n',
            name="int.toml",
        )
    )
    assert unit_cfg.tables[0] == int_cfg.tables[0]
    assert unit_cfg.tables[0].chunk_width == 100_000
    assert unit_cfg.tables[0].fetch_size == 5_000
    assert unit_cfg.tables[0].batch_rows == 1_500_000


@pytest.mark.parametrize(
    ("toml_body", "expected_match"),
    [
        (f'[global]\nmax_batch_bytes = "0B"\n{_BASE_TABLE}', "max_batch_bytes must be a positive"),
        (f'[global]\nmax_part_bytes = "0.5B"\n{_BASE_TABLE}', "max_part_bytes must be a positive"),
        (f'[global]\nfetch_size = "0K"\n{_BASE_TABLE}', "fetch_size must be a positive integer"),
        (f'[global]\nmax_part_rows = "0M"\n{_BASE_TABLE}', "max_part_rows must be a positive"),
        (
            f'{_BASE_TABLE}mode = "chunked"\nsplit_key = "ID"\n'
            'split_key_type = "int"\nchunk_width = "0K"\n',
            "chunk_width must be positive",
        ),
    ],
)
def test_rejects_zero_or_sub_unit_for_positive_fields(
    tmp_path: Path, toml_body: str, expected_match: str
) -> None:
    cfg_path = _write_toml(tmp_path, toml_body)
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)


@pytest.mark.parametrize(
    ("toml_body", "expected_match"),
    [
        (f'[global]\nmax_part_bytes = ""\n{_BASE_TABLE}', r"invalid max_part_bytes ''"),
        (f'[global]\nmax_part_bytes = "-10MB"\n{_BASE_TABLE}', r"invalid max_part_bytes '-10MB'"),
        (f'[global]\nmax_part_bytes = "1024"\n{_BASE_TABLE}', r"invalid max_part_bytes '1024'"),
        (f'[global]\nmax_part_bytes = ".5GB"\n{_BASE_TABLE}', r"invalid max_part_bytes '\.5GB'"),
        (f'[global]\nmax_part_bytes = "1."\n{_BASE_TABLE}', r"invalid max_part_bytes '1\.'"),
        (
            f'[global]\nmax_part_bytes = "1.2.3M"\n{_BASE_TABLE}',
            r"invalid max_part_bytes '1\.2\.3M'",
        ),
        (f'[global]\nmax_part_bytes = "10PB"\n{_BASE_TABLE}', r"invalid max_part_bytes '10PB'"),
        (f'[global]\nmax_part_bytes = "10foo"\n{_BASE_TABLE}', r"invalid max_part_bytes '10foo'"),
        (f'[global]\nfetch_size = "-1K"\n{_BASE_TABLE}', r"invalid fetch_size '-1K'"),
        (f'[global]\nmax_part_rows = "10MB"\n{_BASE_TABLE}', r"invalid max_part_rows '10MB'"),
        (f'[global]\nmax_chunks = "10T"\n{_BASE_TABLE}', r"invalid max_chunks '10T'"),
        (f'{_BASE_TABLE}fetch_size = "10MB"\n', r"invalid fetch_size '10MB'"),
    ],
)
def test_rejects_invalid_scaled_string_formats(
    tmp_path: Path, toml_body: str, expected_match: str
) -> None:
    cfg_path = _write_toml(tmp_path, toml_body)
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)


@pytest.mark.parametrize(
    ("toml_body", "expected_match"),
    [
        (f"[global]\nmax_part_bytes = true\n{_BASE_TABLE}", "max_part_bytes must be an integer"),
        (f"[global]\nmax_part_bytes = 10.5\n{_BASE_TABLE}", "max_part_bytes must be an integer"),
        (f"[global]\nmax_part_bytes = [10]\n{_BASE_TABLE}", "max_part_bytes must be an integer"),
        (f"[global]\ndisk_free_threshold_bytes = {{ a = 1 }}\n{_BASE_TABLE}", "must be an integer"),
        (f"[global]\nfetch_size = true\n{_BASE_TABLE}", "fetch_size must be an integer"),
        (f"[global]\nmax_part_rows = 1.5\n{_BASE_TABLE}", "max_part_rows must be an integer"),
        (f"{_BASE_TABLE}batch_rows = [100]\n", "batch_rows must be an integer"),
    ],
)
def test_rejects_non_integer_non_string_scaled_types(
    tmp_path: Path, toml_body: str, expected_match: str
) -> None:
    cfg_path = _write_toml(tmp_path, toml_body)
    with pytest.raises(ConfigurationError, match=expected_match):
        TomlConfigLoader().load_app_config(cfg_path)
