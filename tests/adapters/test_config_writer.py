"""Behavior tests for TomlKitConfigWriter comment preservation and sequential backups."""

from __future__ import annotations

import stat
from datetime import timedelta
from pathlib import Path

import pytest

from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader
from oracle2parquet.adapters.outbound.config_writer import TomlKitConfigWriter
from oracle2parquet.domain.errors import ConfigurationError
from oracle2parquet.domain.recommendation import (
    GlobalRecommendation,
    RecommendationReport,
    TableRecommendation,
)
from oracle2parquet.domain.schema import TableIdentifier


def _sample_report(*, skip_chunk_width: bool = False) -> RecommendationReport:
    return RecommendationReport(
        global_rec=GlobalRecommendation(
            parallelism=1,
            max_recommended_parallelism=2,
            disk_free_threshold_bytes=20 * 1024**3,
            max_part_bytes=200 * 1024**2,
            max_part_rows=500_000,
        ),
        table_recs=(
            TableRecommendation(
                table=TableIdentifier("APP", "ORDERS"),
                fetch_size=2_000,
                chunk_width=timedelta(days=7),
                estimated_row_bytes=512,
                stats_source="oracle_stats",
                split_key_nullable=False,
                skip_chunk_width_reason=(
                    "existing table run" if skip_chunk_width else None
                ),
            ),
        ),
    )


def test_config_writer_preserves_comments_and_rotates_backup_names(tmp_path: Path) -> None:
    cfg_path = tmp_path / "config.toml"
    original = (
        "# header comment\n"
        "[global]\n"
        'output_dir = "/tmp/out"\n'
        'state_db_path = "/tmp/state.db"\n'
        "parallelism = 2 # keep inline comment\n\n"
        "[[tables]]\n"
        'owner = "app"\n'
        'table_name = "orders"\n'
        'mode = "chunked"\n'
        'split_key = "CREATED_AT"\n'
        'split_key_type = "datetime"\n'
        'chunk_width = "1d"\n'
    )
    cfg_path.write_text(original, encoding="utf-8")
    cfg_path.chmod(0o640)
    writer = TomlKitConfigWriter()

    bak0 = writer.apply_recommendations(cfg_path, _sample_report())
    bak1 = writer.apply_recommendations(cfg_path, _sample_report())
    updated_text = cfg_path.read_text(encoding="utf-8")
    reloaded = TomlConfigLoader().load_app_config(cfg_path)

    assert (bak0.name, bak1.name) == ("config.toml.bak", "config.toml.bak1")
    assert "# header comment" in updated_text
    assert "# keep inline comment" in updated_text
    assert reloaded.tables[0].chunk_width == timedelta(days=7)
    assert stat.S_IMODE(cfg_path.stat().st_mode) <= 0o640


def test_config_writer_skips_chunk_width_when_protected(tmp_path: Path) -> None:
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        "[global]\n"
        'output_dir = "/tmp/out"\n'
        'state_db_path = "/tmp/state.db"\n\n'
        "[[tables]]\n"
        'owner = "APP"\n'
        'table_name = "ORDERS"\n'
        'mode = "chunked"\n'
        'split_key = "CREATED_AT"\n'
        'split_key_type = "datetime"\n'
        'chunk_width = "1d"\n',
        encoding="utf-8",
    )

    TomlKitConfigWriter().apply_recommendations(cfg_path, _sample_report(skip_chunk_width=True))
    reloaded = TomlConfigLoader().load_app_config(cfg_path)

    assert reloaded.tables[0].chunk_width == timedelta(days=1)
    assert reloaded.tables[0].fetch_size == 2_000


def test_config_writer_rejects_missing_or_invalid_structure(tmp_path: Path) -> None:
    writer = TomlKitConfigWriter()
    missing = tmp_path / "missing.toml"
    with pytest.raises(ConfigurationError, match="failed to read config file"):
        writer.apply_recommendations(missing, _sample_report())

    bad = tmp_path / "bad.toml"
    bad.write_text('global = "not_a_table"\n', encoding="utf-8")
    with pytest.raises(ConfigurationError, match="must be a TOML table"):
        writer.apply_recommendations(bad, _sample_report())
