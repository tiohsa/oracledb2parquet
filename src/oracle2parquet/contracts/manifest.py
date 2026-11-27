"""Manifest contract matching docs/SPEC.md section 6.6."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class ManifestFileEntry:
    """Metadata for a single output Parquet file."""

    path: str
    byte_size: int
    row_count: int = 0


@dataclass(frozen=True, slots=True)
class ManifestChunkEntry:
    """Per-chunk extraction summary recorded in a table manifest."""

    chunk_id: str
    status: str
    row_count: int
    files: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ManifestVerification:
    """Hierarchical verification results recorded in a table manifest."""

    footer_matched: bool
    min_max_matched: bool | None = None
    verify_count_executed: bool = False
    db_count: int | None = None


@dataclass(frozen=True, slots=True)
class TableManifest:
    """Immutable summary of an extracted table."""

    table_name: str
    config_hash: str
    status: str
    total_rows: int
    chunks: tuple[ManifestChunkEntry, ...]
    files: tuple[ManifestFileEntry, ...]
    verification: ManifestVerification
    started_at: str
    finished_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize the manifest to a JSON-compatible dictionary."""
        return asdict(self)

    def to_json(self) -> str:
        """Serialize the manifest to formatted JSON."""
        return json.dumps(self.to_dict(), indent=2, ensure_ascii=False)
