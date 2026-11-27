"""In-memory outbound adapters for planning use-case tests."""

from __future__ import annotations

from datetime import datetime

from oracle2parquet.domain.chunking import BoundaryValue
from oracle2parquet.domain.ports import MinMaxProviderPort, SchemaCatalogPort
from oracle2parquet.domain.schema import ColumnSpec, TableIdentifier


def _clamp_bounds(
    min_v: BoundaryValue,
    max_v: BoundaryValue,
    range_start: BoundaryValue | None,
    range_end: BoundaryValue | None,
) -> tuple[BoundaryValue | None, BoundaryValue | None]:
    if isinstance(min_v, datetime) and isinstance(max_v, datetime):
        lo = range_start if isinstance(range_start, datetime) and range_start > min_v else min_v
        hi = range_end if isinstance(range_end, datetime) and range_end < max_v else max_v
        return (None, None) if lo > hi else (lo, hi)
    if isinstance(min_v, int) and isinstance(max_v, int):
        lo_i = range_start if isinstance(range_start, int) and range_start > min_v else min_v
        hi_i = range_end if isinstance(range_end, int) and range_end < max_v else max_v
        return (None, None) if lo_i > hi_i else (lo_i, hi_i)
    return (min_v, max_v)


class InMemoryPlanningSchemaCatalog(SchemaCatalogPort):
    """In-memory SchemaCatalogPort keyed by TableIdentifier."""

    def __init__(self, tables: dict[TableIdentifier, tuple[ColumnSpec, ...]]) -> None:
        self._tables = dict(tables)

    def list_columns(self, table: TableIdentifier) -> tuple[ColumnSpec, ...]:
        """Return columns for table, or empty tuple when absent."""
        return self._tables.get(table, ())


class InMemoryMinMaxProvider(MinMaxProviderPort):
    """In-memory MinMaxProviderPort keyed by (TableIdentifier, split_key)."""

    def __init__(
        self,
        bounds: dict[
            tuple[TableIdentifier, str], tuple[BoundaryValue | None, BoundaryValue | None]
        ],
    ) -> None:
        self._bounds = {
            (table, key.strip().upper()): value for (table, key), value in bounds.items()
        }
        self.calls: list[
            tuple[TableIdentifier, str, BoundaryValue | None, BoundaryValue | None]
        ] = []

    def get_min_max(
        self,
        table: TableIdentifier,
        split_key: str,
        *,
        range_start: BoundaryValue | None = None,
        range_end: BoundaryValue | None = None,
    ) -> tuple[BoundaryValue | None, BoundaryValue | None]:
        """Return configured (min, max) bounds clamped to optional range, or (None, None)."""
        self.calls.append((table, split_key, range_start, range_end))
        min_v, max_v = self._bounds.get((table, split_key.strip().upper()), (None, None))
        if min_v is None or max_v is None:
            return (None, None)
        if range_start is None and range_end is None:
            return (min_v, max_v)
        return _clamp_bounds(min_v, max_v, range_start, range_end)
