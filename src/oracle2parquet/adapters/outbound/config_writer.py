"""Comment-preserving atomic TOML configuration writer powered by tomlkit."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import tomlkit
from tomlkit.container import Container
from tomlkit.items import AoT, Table

from oracle2parquet.adapters.outbound.config_loader import validate_toml_content
from oracle2parquet.domain.errors import ConfigurationError
from oracle2parquet.domain.recommendation import (
    GlobalRecommendation,
    RecommendationReport,
    TableRecommendation,
    format_byte_size,
    format_count_size,
    format_duration,
)
from oracle2parquet.domain.schema import TableIdentifier
from oracle2parquet.infrastructure.fs import atomic_write_text_with_backup


def _ensure_global_section(doc: tomlkit.TOMLDocument) -> Table | Container:
    existing = doc.get("global")
    if isinstance(existing, (Table, Container)):
        return existing
    if existing is not None:
        raise ConfigurationError("[global] section must be a TOML table")
    section = tomlkit.table()
    doc.add("global", section)
    return section


def _apply_global_updates(
    global_section: Table | Container, global_rec: GlobalRecommendation
) -> None:
    global_section["parallelism"] = global_rec.parallelism
    global_section["disk_free_threshold_bytes"] = format_byte_size(
        global_rec.disk_free_threshold_bytes
    )
    global_section["max_part_bytes"] = format_byte_size(global_rec.max_part_bytes)
    global_section["max_part_rows"] = format_count_size(global_rec.max_part_rows)


def _format_chunk_width_value(chunk_width: int | timedelta) -> str | int:
    if isinstance(chunk_width, timedelta):
        return format_duration(chunk_width)
    return format_count_size(chunk_width)


def _apply_table_update(table_item: Table | Container, rec: TableRecommendation) -> None:
    table_item["fetch_size"] = format_count_size(rec.fetch_size)
    if rec.chunk_width is not None and rec.skip_chunk_width_reason is None:
        table_item["chunk_width"] = _format_chunk_width_value(rec.chunk_width)


def _match_table_identifier(table_item: Table | Container) -> TableIdentifier | None:
    owner = table_item.get("owner")
    table_name = table_item.get("table_name")
    if isinstance(owner, str) and isinstance(table_name, str):
        return TableIdentifier(owner=owner, table_name=table_name)
    return None


def _apply_tables_updates(
    doc: tomlkit.TOMLDocument, table_recs: tuple[TableRecommendation, ...]
) -> None:
    by_id = {rec.table: rec for rec in table_recs}
    raw_tables = doc.get("tables")
    if raw_tables is None:
        return
    if not isinstance(raw_tables, AoT):
        raise ConfigurationError("'tables' must be an array of tables ([[tables]])")
    for entry in raw_tables:
        if not isinstance(entry, (Table, Container)):
            continue
        ident = _match_table_identifier(entry)
        if ident is not None and ident in by_id:
            _apply_table_update(entry, by_id[ident])


class TomlKitConfigWriter:
    """ConfigWriterPort implementation preserving comments and formatting via tomlkit."""

    def apply_recommendations(
        self, config_path: Path, report: RecommendationReport
    ) -> Path:
        """Back up config_path and atomically write recommended global/table values."""
        try:
            raw_text = config_path.read_text(encoding="utf-8")
        except OSError as exc:
            raise ConfigurationError(f"failed to read config file {config_path}: {exc}") from exc

        doc = tomlkit.parse(raw_text)
        global_section = _ensure_global_section(doc)
        _apply_global_updates(global_section, report.global_rec)
        _apply_tables_updates(doc, report.table_recs)

        rendered = tomlkit.dumps(doc)
        validate_toml_content(rendered)
        return atomic_write_text_with_backup(config_path, rendered)
