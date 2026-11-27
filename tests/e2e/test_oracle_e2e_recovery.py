"""Live Oracle Free E2E tests for parallel rotation, permissions, and signal recovery."""

from __future__ import annotations

import signal
from pathlib import Path

import pytest

from oracle2parquet.adapters.inbound.cli import EXIT_DISK_FULL, EXIT_OK, EXIT_SIGNAL
from tests.e2e.helpers import (
    E2EGlobalOptions,
    OracleE2EEnv,
    file_mode_bits,
    read_manifest,
    read_parquet_file_meta,
    read_ready_jsonl,
    read_sqlite_chunk_statuses,
    read_table_parquet_rows,
    run_cli_and_signal,
    run_cli_subprocess,
    write_e2e_config,
)

BULK_5000_TOML = (
    '[[tables]]\nowner = "E2E_APP"\ntable_name = "BULK_TBL"\nmode = "chunked"\n'
    'split_key = "ID"\nsplit_key_type = "int"\nchunk_width = 5000\n'
)
BULK_2500_TOML = BULK_5000_TOML.replace("chunk_width = 5000", "chunk_width = 2500")


def _has_staging_leftovers(table_dir: Path) -> bool:
    staging_dir = table_dir / ".staging"
    has_staging_entries = staging_dir.exists() and any(staging_dir.iterdir())
    return has_staging_entries or any(table_dir.rglob("*.parquet.tmp"))


@pytest.mark.e2e
def test_e2e_parallel_rotation_zstd_ready_and_permissions(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    opts = E2EGlobalOptions(parallelism=2, max_part_rows=2000)
    cfg = write_e2e_config(tmp_path, BULK_5000_TOML, options=opts)
    rc, _, _ = run_cli_subprocess(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    output_dir = tmp_path / "output"
    files, _, _ = read_table_parquet_rows(output_dir, "E2E_APP", "BULK_TBL")
    manifest = read_manifest(output_dir, "E2E_APP", "BULK_TBL")
    ready_entries = read_ready_jsonl(output_dir)
    metas = [read_parquet_file_meta(path) for path in files]
    manifest_path = output_dir / "_manifests" / "tables" / "E2E_APP_BULK_TBL.json"

    assert rc == EXIT_OK
    assert all(
        any(p.name.endswith(sfx) for p in files)
        for sfx in ("_part000001.parquet", "_part000002.parquet")
    )
    assert (
        bool(metas),
        {codec for codec, _ in metas},
        all(0 < rows <= 2000 for _, rows in metas),
    ) == (True, {"ZSTD"}, True)
    assert (
        len(ready_entries) >= 5,
        manifest["total_rows"],
        manifest["verification"]["db_count"],
    ) == (True, 25000, 25000)
    assert {file_mode_bits(p) for p in [manifest_path, *files]} == {0o640}


@pytest.mark.e2e
def test_e2e_sigterm_graceful_stop_and_resume(tmp_path: Path, oracle_e2e_env: OracleE2EEnv) -> None:
    opts = E2EGlobalOptions(parallelism=1, max_part_rows=500, fetch_size=25, batch_rows=25)
    cfg = write_e2e_config(tmp_path, BULK_2500_TOML, options=opts)
    table_dir = tmp_path / "output" / "E2E_APP.BULK_TBL"
    rc_sig = run_cli_and_signal(["--config", str(cfg)], oracle_e2e_env, table_dir, signal.SIGTERM)
    staging_left = _has_staging_leftovers(table_dir)
    rc_resume, _, _ = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "BULK_TBL")
    ids = [int(r["ID"]) for r in rows]

    assert rc_sig == EXIT_SIGNAL
    assert not staging_left
    assert rc_resume == EXIT_OK
    assert (len(ids), len(set(ids)), min(ids), max(ids)) == (25000, 25000, 1, 25000)


@pytest.mark.e2e
def test_e2e_sigkill_crash_recovery_and_resume(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    opts = E2EGlobalOptions(parallelism=1, max_part_rows=500, fetch_size=25, batch_rows=25)
    cfg = write_e2e_config(tmp_path, BULK_2500_TOML, options=opts)
    table_dir = tmp_path / "output" / "E2E_APP.BULK_TBL"
    rc_sig = run_cli_and_signal(["--config", str(cfg)], oracle_e2e_env, table_dir, signal.SIGKILL)
    rc_resume, _, _ = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)
    staging_left = _has_staging_leftovers(table_dir)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "BULK_TBL")
    ids = [int(r["ID"]) for r in rows]

    assert rc_sig == -signal.SIGKILL
    assert rc_resume == EXIT_OK
    assert not staging_left
    assert (len(ids), len(set(ids)), min(ids), max(ids)) == (25000, 25000, 1, 25000)


@pytest.mark.e2e
def test_e2e_max_part_bytes_rotation(tmp_path: Path, oracle_e2e_env: OracleE2EEnv) -> None:
    opts = E2EGlobalOptions(
        parallelism=1, max_part_bytes=5_000, max_part_rows=1_000_000, fetch_size=1000
    )
    cfg = write_e2e_config(tmp_path, BULK_5000_TOML, options=opts)
    rc, _, _ = run_cli_subprocess(["--config", str(cfg), "--verify-count"], oracle_e2e_env)
    files, _, _ = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "BULK_TBL")
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "BULK_TBL")

    assert rc == EXIT_OK
    assert len(files) > 5
    assert (manifest["total_rows"], manifest["verification"]["db_count"]) == (25000, 25000)


@pytest.mark.e2e
def test_e2e_sigint_graceful_stop_and_resume(tmp_path: Path, oracle_e2e_env: OracleE2EEnv) -> None:
    opts = E2EGlobalOptions(parallelism=1, max_part_rows=500, fetch_size=25, batch_rows=25)
    cfg = write_e2e_config(tmp_path, BULK_2500_TOML, options=opts)
    table_dir = tmp_path / "output" / "E2E_APP.BULK_TBL"
    rc_sig = run_cli_and_signal(["--config", str(cfg)], oracle_e2e_env, table_dir, signal.SIGINT)
    staging_left = _has_staging_leftovers(table_dir)
    rc_resume, _, _ = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)
    _, _, rows = read_table_parquet_rows(tmp_path / "output", "E2E_APP", "BULK_TBL")
    ids = [int(r["ID"]) for r in rows]

    assert rc_sig == EXIT_SIGNAL
    assert not staging_left
    assert rc_resume == EXIT_OK
    assert (len(ids), len(set(ids)), min(ids), max(ids)) == (25000, 25000, 1, 25000)


@pytest.mark.e2e
def test_e2e_parallel_sigterm_recovery_and_sqlite_states(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    opts = E2EGlobalOptions(parallelism=2, max_part_rows=500, fetch_size=25, batch_rows=25)
    cfg = write_e2e_config(tmp_path, BULK_2500_TOML, options=opts)
    table_dir = tmp_path / "output" / "E2E_APP.BULK_TBL"
    rc_sig = run_cli_and_signal(["--config", str(cfg)], oracle_e2e_env, table_dir, signal.SIGTERM)
    mid_statuses = read_sqlite_chunk_statuses(tmp_path / "state.db", "E2E_APP", "BULK_TBL")
    rc_resume, _, _ = run_cli_subprocess(
        ["--config", str(cfg), "--verify-count"], oracle_e2e_env
    )
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "BULK_TBL")
    end_statuses = read_sqlite_chunk_statuses(tmp_path / "state.db", "E2E_APP", "BULK_TBL")

    assert rc_sig == EXIT_SIGNAL
    assert any(st == "pending" for st, _ in mid_statuses.values())
    assert rc_resume == EXIT_OK
    assert (manifest["total_rows"], manifest["verification"]["db_count"]) == (25000, 25000)
    assert all(st == "completed" for st, _ in end_statuses.values())


@pytest.mark.e2e
def test_e2e_parallel_sigkill_crash_recovery(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    opts = E2EGlobalOptions(parallelism=2, max_part_rows=500, fetch_size=25, batch_rows=25)
    cfg = write_e2e_config(tmp_path, BULK_2500_TOML, options=opts)
    table_dir = tmp_path / "output" / "E2E_APP.BULK_TBL"
    rc_sig = run_cli_and_signal(["--config", str(cfg)], oracle_e2e_env, table_dir, signal.SIGKILL)
    rc_resume, _, _ = run_cli_subprocess(
        ["--config", str(cfg), "--verify-count"], oracle_e2e_env
    )
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "BULK_TBL")

    assert rc_sig == -signal.SIGKILL
    assert rc_resume == EXIT_OK
    assert not _has_staging_leftovers(table_dir)
    assert (manifest["total_rows"], manifest["verification"]["db_count"]) == (25000, 25000)


@pytest.mark.e2e
def test_e2e_partial_chunk_evacuation_and_resume(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    opts = E2EGlobalOptions(parallelism=1, max_part_rows=5000, fetch_size=100, batch_rows=100)
    cfg = write_e2e_config(tmp_path, BULK_2500_TOML, options=opts)
    table_dir = tmp_path / "output" / "E2E_APP.BULK_TBL"
    rc_sig = run_cli_and_signal(
        ["--config", str(cfg)], oracle_e2e_env, table_dir, signal.SIGTERM, wait_for_parquet=True
    )
    evacuated = sorted(p.name for p in table_dir.glob("*.parquet"))
    for p in table_dir.glob("*.parquet"):
        p.unlink()
    rc_resume, _, _ = run_cli_subprocess(["--config", str(cfg)], oracle_e2e_env)
    remaining_names = {p.name for p in table_dir.glob("*.parquet")}
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "BULK_TBL")

    assert (rc_sig, rc_resume) == (EXIT_SIGNAL, EXIT_OK)
    assert len(evacuated) >= 1
    assert set(evacuated).isdisjoint(remaining_names)
    assert manifest["total_rows"] == 25000


@pytest.mark.e2e
def test_e2e_disk_full_guard_then_resume_after_freeing_space(
    tmp_path: Path, oracle_e2e_env: OracleE2EEnv
) -> None:
    full_cfg = write_e2e_config(
        tmp_path,
        BULK_5000_TOML,
        options=E2EGlobalOptions(disk_free_threshold_bytes=10**16),
    )
    rc_full, out_full, err_full = run_cli_subprocess(["--config", str(full_cfg)], oracle_e2e_env)
    ok_cfg = write_e2e_config(
        tmp_path,
        BULK_5000_TOML,
        options=E2EGlobalOptions(disk_free_threshold_bytes=100),
    )
    rc_ok, _, _ = run_cli_subprocess(["--config", str(ok_cfg), "--verify-count"], oracle_e2e_env)
    manifest = read_manifest(tmp_path / "output", "E2E_APP", "BULK_TBL")
    msg = (out_full + err_full).lower()

    assert rc_full == EXIT_DISK_FULL
    assert "free" in msg or "disk" in msg
    assert rc_ok == EXIT_OK
    assert (manifest["total_rows"], manifest["verification"]["db_count"]) == (25000, 25000)
