"""In-memory SchemaCatalogPort adapter for reference verification and tests."""

from oracle2parquet.domain.reference_example import ColumnSpec, SchemaCatalogPort


class InMemorySchemaCatalog(SchemaCatalogPort):
    """Deterministic in-memory catalog implementing SchemaCatalogPort."""

    def __init__(self, tables: dict[str, tuple[ColumnSpec, ...]]) -> None:
        self._tables = {k.strip().upper(): v for k, v in tables.items()}

    def list_columns(self, table_name: str) -> tuple[ColumnSpec, ...]:
        """Return columns for a table, or an empty tuple when absent."""
        return self._tables.get(table_name.strip().upper(), ())
