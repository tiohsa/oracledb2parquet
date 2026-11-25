"""Manifest contract matching SPEC.md section 5.6."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TableManifest:
    """Immutable summary of an extracted table."""

    table_name: str
    config_hash: str
    status: str
    total_rows: int
    files: tuple[str, ...]
