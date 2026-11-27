"""Typed helpers for live Oracle Free E2E tests."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pyarrow.parquet as pq

from oracle2parquet.adapters.inbound.cli import CliRuntime, main
from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader
from oracle2parquet.adapters.outbound.sqlite_state_repository import SqliteStateRepository
from oracle2parquet.domain.schema import TableIdentifier


@dataclass(frozen=True, slots=True)
class OracleE2EEnv:
    """Connection info for a live disposable Oracle Free E2E database."""

    dsn: str
    reader_user: str
    reader_password: str


@dataclass(frozen=True, slots=True)
class E2EGlobalOptions:
    """Optional [global] configuration overrides for E2E TOML configs."""

    parallelism: int = 1
    disk_free_threshold_bytes: int = 100
    max_part_bytes: int = 10_000_000
    max_part_rows: int = 1000
    max_chunks: int = 100
    fetch_size: int | None = None
    batch_rows: int | None = None


def write_e2e_config(
    base_dir: Path,
    tables_toml: str,
    *,
    log_file: Path | None = None,
    options: E2EGlobalOptions | None = None,
) -> Path:
    """Write a temporary TOML configuration file for E2E CLI runs."""
    base_dir.mkdir(parents=True, exist_ok=True)
    opts = options if options is not None else E2EGlobalOptions()
    output_dir = base_dir / "output"
    state_db = base_dir / "state.db"
    optional_lines = ""
    if opts.fetch_size is not None:
        optional_lines += f"fetch_size = {opts.fetch_size}\n"
    if opts.batch_rows is not None:
        optional_lines += f"batch_rows = {opts.batch_rows}\n"
    if log_file is not None:
        optional_lines += f'log_file = "{log_file}"\n'
    content = (
        "[global]\n"
        f'output_dir = "{output_dir}"\n'
        f'state_db_path = "{state_db}"\n'
        f"parallelism = {opts.parallelism}\n"
        f"disk_free_threshold_bytes = {opts.disk_free_threshold_bytes}\n"
        f"max_part_bytes = {opts.max_part_bytes}\n"
        f"max_part_rows = {opts.max_part_rows}\n"
        f"max_chunks = {opts.max_chunks}\n"
        f"{optional_lines}\n"
        f"{tables_toml}"
    )
    cfg_path = base_dir / "config.toml"
    cfg_path.write_text(content, encoding="utf-8")
    return cfg_path


def _subprocess_env(oracle_env: OracleE2EEnv) -> dict[str, str]:
    return {
        **os.environ,
        "ORACLE_USER": oracle_env.reader_user,
        "ORACLE_PASSWORD": oracle_env.reader_password,
        "ORACLE_DSN": oracle_env.dsn,
    }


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


async def _run_cli_subprocess_async(
    args: list[str],
    oracle_env: OracleE2EEnv,
) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "oracle2parquet.adapters.inbound.cli",
        *args,
        env=_subprocess_env(oracle_env),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout_bytes, stderr_bytes = await proc.communicate()
    rc = proc.returncode if proc.returncode is not None else -1
    return (
        rc,
        stdout_bytes.decode("utf-8", errors="replace"),
        stderr_bytes.decode("utf-8", errors="replace"),
    )


def run_cli_subprocess(
    args: list[str],
    oracle_env: OracleE2EEnv,
) -> tuple[int, str, str]:
    """Run the CLI in a fresh subprocess and return (exit_code, stdout, stderr)."""
    return asyncio.run(_run_cli_subprocess_async(args, oracle_env))


async def _run_cli_and_signal_async(
    args: list[str],
    oracle_env: OracleE2EEnv,
    watch_dir: Path,
    sig: int,
    *,
    wait_for_parquet: bool = False,
) -> int:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "oracle2parquet.adapters.inbound.cli",
        *args,
        env=_subprocess_env(oracle_env),
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 30.0
    staging_dir = watch_dir / ".staging"
    while time.monotonic() < deadline:
        ready = (
            any(watch_dir.glob("*.parquet")) if wait_for_parquet else staging_dir.exists()
        )
        if ready:
            os.kill(proc.pid, sig)
            return await proc.wait()
        if proc.returncode is not None:
            raise RuntimeError(
                f"CLI exited with code {proc.returncode} before {watch_dir} became ready"
            )
        await asyncio.sleep(0.05)
    proc.kill()
    await proc.wait()
    raise TimeoutError(f"{watch_dir} did not become ready within 30s")


def run_cli_and_signal(
    args: list[str],
    oracle_env: OracleE2EEnv,
    watch_dir: Path,
    sig: int,
    *,
    wait_for_parquet: bool = False,
) -> int:
    """Spawn CLI subprocess, wait for watch_dir readiness, send signal, and return exit code."""
    return asyncio.run(
        _run_cli_and_signal_async(
            args, oracle_env, watch_dir, sig, wait_for_parquet=wait_for_parquet
        )
    )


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


def read_parquet_file_meta(path: Path) -> tuple[str, int]:
    """Return (compression_codec, num_rows) for a Parquet file."""
    meta = pq.read_metadata(path)
    codec = ""
    if meta.num_row_groups > 0 and meta.row_group(0).num_columns > 0:
        codec = str(meta.row_group(0).column(0).compression)
    return codec, int(meta.num_rows)


def read_manifest(output_dir: Path, owner: str, table_name: str) -> dict[str, Any]:
    """Read and parse the JSON manifest for a table."""
    manifest_path = output_dir / "_manifests" / "tables" / f"{owner}_{table_name}.json"
    return cast(dict[str, Any], json.loads(manifest_path.read_text(encoding="utf-8")))


def read_ready_jsonl(output_dir: Path) -> list[dict[str, Any]]:
    """Read and parse all *.ready.jsonl entries under output_dir/_manifests/tables."""
    tables_dir = output_dir / "_manifests" / "tables"
    if not tables_dir.exists():
        return []
    entries: list[dict[str, Any]] = []
    for path in sorted(tables_dir.glob("*.ready.jsonl")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                entries.append(cast(dict[str, Any], json.loads(line)))
    return entries


def file_mode_bits(path: Path) -> int:
    """Return POSIX permission mode bits (0o777 mask) for a file."""
    return path.stat().st_mode & 0o777


def read_sqlite_chunk_statuses(
    state_db: Path, owner: str, table_name: str
) -> dict[str, tuple[str, int]]:
    """Return {chunk_id: (status, row_count)} from SQLite state DB."""
    with SqliteStateRepository(state_db) as repo:
        chunks = repo.list_chunks(TableIdentifier(owner, table_name))
        return {c.chunk.chunk_id: (c.status, c.row_count) for c in chunks}
