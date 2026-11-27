"""Typed helpers for live Oracle Free E2E tests."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pyarrow.parquet as pq

from oracle2parquet.adapters.inbound.cli import CliRuntime, main
from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader


@dataclass(frozen=True, slots=True)
class OracleE2EEnv:
    """Connection info for a live disposable Oracle Free E2E database."""

    dsn: str
    reader_user: str
    reader_password: str


def write_e2e_config(
    base_dir: Path,
    tables_toml: str,
    *,
    log_file: Path | None = None,
) -> Path:
    """Write a temporary TOML configuration file for E2E CLI runs."""
    base_dir.mkdir(parents=True, exist_ok=True)
    output_dir = base_dir / "output"
    state_db = base_dir / "state.db"
    log_line = f'log_file = "{log_file}"\n' if log_file is not None else ""
    content = (
        "[global]\n"
        f'output_dir = "{output_dir}"\n'
        f'state_db_path = "{state_db}"\n'
        "parallelism = 1\n"
        "disk_free_threshold_bytes = 100\n"
        "max_part_bytes = 10000000\n"
        "max_part_rows = 1000\n"
        "max_chunks = 100\n"
        f"{log_line}\n"
        f"{tables_toml}"
    )
    cfg_path = base_dir / "config.toml"
    cfg_path.write_text(content, encoding="utf-8")
    return cfg_path


def run_cli_with_env(
    args: list[str],
    oracle_env: OracleE2EEnv,
) -> int:
    """Invoke the CLI entrypoint with real OracleThinAdapter and E2E credentials."""
    loader = TomlConfigLoader(
        env={
            "ORACLE_USER": oracle_env.reader_user,
            "ORACLE_PASSWORD": oracle_env.reader_password,
            "ORACLE_DSN": oracle_env.dsn,
        }
    )
    return main(args, runtime=CliRuntime(config_loader=loader))


def read_table_parquet_rows(
    output_dir: Path,
    owner: str,
    table_name: str,
) -> tuple[list[Path], dict[str, str], list[dict[str, Any]]]:
    """Read all Parquet part files for a table and return files, schema types, and rows."""
    table_dir = output_dir / f"{owner}.{table_name}"
    files = sorted(table_dir.glob("*.parquet"))
    rows: list[dict[str, Any]] = []
    schema_types: dict[str, str] = {}
    for path in files:
        table = pq.read_table(path)
        schema_types = {field.name: str(field.type) for field in table.schema}
        rows.extend(table.to_pylist())
    return files, schema_types, rows


def read_manifest(output_dir: Path, owner: str, table_name: str) -> dict[str, Any]:
    """Read and parse the JSON manifest for a table."""
    manifest_path = output_dir / "_manifests" / "tables" / f"{owner}_{table_name}.json"
    return cast(dict[str, Any], json.loads(manifest_path.read_text(encoding="utf-8")))
