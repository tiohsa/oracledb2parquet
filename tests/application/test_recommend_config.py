"""Behavior tests for RecommendConfigUseCase through its public contract."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from oracle2parquet.adapters.outbound.in_memory_recommendation import (
    InMemoryHostResourceProvider,
    InMemoryTableStatsProvider,
)
from oracle2parquet.application.recommendation import (
    PlannedTableContext,
    RecommendConfigInput,
    RecommendConfigUseCase,
)
from oracle2parquet.domain.config import AppConfig, JoinCondition, JoinConfig, TableConfig
from oracle2parquet.domain.errors import PermanentOracleError
from oracle2parquet.domain.recommendation import HostResources, TableStats
from oracle2parquet.domain.schema import ColumnSpec, TableIdentifier

ORDERS_ID = TableIdentifier("APP", "ORDERS")


def test_recommend_config_uses_oracle_stats_and_flags_nullable_split_key(
    tmp_path: Path,
) -> None:
    host = HostResources(
        cpu_count=8,
        total_memory_bytes=16 * 1024**3,
        disk_total_bytes=200 * 1024**3,
        disk_available_bytes=180 * 1024**3,
    )
    table = TableConfig(
        owner="APP", table_name="ORDERS", mode="chunked",
        split_key="ID", split_key_type="int", chunk_width=10,
    )
    cols = (
        ColumnSpec("ID", "NUMBER", 18, 0, nullable=True),
        ColumnSpec("NAME", "VARCHAR2", data_length=200),
    )
    use_case = RecommendConfigUseCase(
        InMemoryHostResourceProvider(host),
        InMemoryTableStatsProvider({ORDERS_ID: TableStats(num_rows=3_000_000, avg_row_len=128)}),
    )
    report = use_case.execute(
        RecommendConfigInput(
            app_config=AppConfig(output_dir=tmp_path / "out", tables=(table,)),
            planned_tables=(PlannedTableContext(table, cols, 1, 3_000_000),),
        )
    )

    assert report.global_rec.parallelism == 1
    assert report.global_rec.max_recommended_parallelism == 4
    assert report.global_rec.disk_free_threshold_bytes == 20 * 1024**3
    assert report.table_recs[0].stats_source == "oracle_stats"
    assert report.table_recs[0].split_key_nullable is True


def test_recommend_config_falls_back_when_stats_provider_raises_domain_error(
    tmp_path: Path,
) -> None:
    class _FailingStatsProvider:
        def get_table_stats(self, table: TableIdentifier) -> TableStats | None:
            raise PermanentOracleError(f"ORA-00942 on {table.qualified_name}")

    host = HostResources(4, 16 * 1024**3, 500 * 1024**3, 400 * 1024**3)
    table = TableConfig(
        owner="APP", table_name="ORDERS", mode="chunked",
        split_key="CREATED_AT", split_key_type="datetime", chunk_width=timedelta(days=1),
    )
    cols = (ColumnSpec("CREATED_AT", "DATE", nullable=False),)
    use_case = RecommendConfigUseCase(InMemoryHostResourceProvider(host), _FailingStatsProvider())
    report = use_case.execute(
        RecommendConfigInput(
            app_config=AppConfig(output_dir=tmp_path / "out", tables=(table,)),
            planned_tables=(
                PlannedTableContext(table, cols, datetime(2025, 1, 1), datetime(2025, 6, 1)),
            ),
            existing_run_tables=frozenset({ORDERS_ID}),
        )
    )

    rec = report.table_recs[0]
    assert rec.stats_source == "column_metadata_fallback"
    assert rec.split_key_nullable is False
    assert rec.skip_chunk_width_reason is not None
    assert "reset-table" in rec.skip_chunk_width_reason


def test_recommend_config_scopes_split_key_nullability_to_main_alias(tmp_path: Path) -> None:
    host = HostResources(4, 16 * 1024**3, 200 * 1024**3, 180 * 1024**3)
    join = JoinConfig("left", "APP", "CUST", "C", (JoinCondition("O", "ID", "C", "ID"),))
    table = TableConfig(
        owner="APP", table_name="ORDERS", alias="O", mode="chunked",
        split_key="ID", split_key_type="int", chunk_width=10, joins=(join,),
    )
    use_case = RecommendConfigUseCase(
        InMemoryHostResourceProvider(host), InMemoryTableStatsProvider()
    )
    main_not_null = (
        ColumnSpec("JOIN_ID", "NUMBER", 18, 0, nullable=True, source_alias="C", source_name="ID"),
        ColumnSpec("ID", "NUMBER", 18, 0, nullable=False, source_alias="O", source_name="ID"),
    )
    main_nullable = (
        ColumnSpec("JOIN_ID", "NUMBER", 18, 0, nullable=False, source_alias="C", source_name="ID"),
        ColumnSpec("ID", "NUMBER", 18, 0, nullable=True, source_alias="O", source_name="ID"),
    )
    app_cfg = AppConfig(output_dir=tmp_path / "out", tables=(table,))
    r1 = use_case.execute(
        RecommendConfigInput(app_cfg, (PlannedTableContext(table, main_not_null, 1, 10),))
    )
    r2 = use_case.execute(
        RecommendConfigInput(app_cfg, (PlannedTableContext(table, main_nullable, 1, 10),))
    )

    assert r1.table_recs[0].split_key_nullable is False
    assert r2.table_recs[0].split_key_nullable is True
    assert r1.global_rec.disk_space_warning is None


def test_recommend_config_sets_disk_space_warning_when_available_below_recommended(
    tmp_path: Path,
) -> None:
    low_disk = HostResources(4, 16 * 1024**3, 200 * 1024**3, 10 * 1024**3)
    table = TableConfig(owner="APP", table_name="ITEMS", mode="full")
    cols = (ColumnSpec("ID", "NUMBER", 18, 0),)
    use_case = RecommendConfigUseCase(
        InMemoryHostResourceProvider(low_disk), InMemoryTableStatsProvider()
    )
    report = use_case.execute(
        RecommendConfigInput(
            app_config=AppConfig(output_dir=tmp_path / "out", tables=(table,)),
            planned_tables=(PlannedTableContext(table, cols, None, None),),
        )
    )

    assert report.global_rec.disk_space_warning is not None
    assert "exit=3" in report.global_rec.disk_space_warning
