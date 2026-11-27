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
