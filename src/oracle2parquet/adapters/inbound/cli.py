"""CLI inbound adapter for oracle2parquet (SPEC.md sections 6.1, 6.6, 7.2)."""

from __future__ import annotations

import argparse
import logging
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import NoReturn

from oracle2parquet.adapters.outbound.config_loader import TomlConfigLoader
from oracle2parquet.adapters.outbound.disk_space_monitor import (
    PosixDiskSpaceMonitor,
    compute_required_free_bytes,
)
from oracle2parquet.adapters.outbound.in_memory_extraction import FsChunkCleaner
from oracle2parquet.adapters.outbound.oracle_extractor import OracleThinAdapter
from oracle2parquet.adapters.outbound.parquet_writer import PyArrowParquetWriter
from oracle2parquet.adapters.outbound.sqlite_state_repository import SqliteStateRepository
from oracle2parquet.application.extraction import (
    ExtractTableDeps,
    ExtractTableInput,
    ExtractTableUseCase,
)
from oracle2parquet.application.manifest import (
    VerifyAndPublishManifestInput,
    VerifyAndPublishManifestUseCase,
    append_ready_chunk_files,
)
from oracle2parquet.application.planning import PlanTableInput, PlanTableOutput, PlanTableUseCase
from oracle2parquet.domain.config import AppConfig, TableConfig
from oracle2parquet.domain.errors import (
    ConfigHashMismatchError,
    ConfigurationError,
    DiskSpaceExhaustedError,
    ExtractionAbortedError,
)
from oracle2parquet.domain.ports import (
    BackoffPort,
    ChunkReaderPort,
    ConfigLoaderPort,
    DiskSpaceMonitorPort,
    MinMaxProviderPort,
    ParquetWriterPort,
    SchemaCatalogPort,
)
from oracle2parquet.domain.schema import TableIdentifier
from oracle2parquet.infrastructure.backoff import SleepBackoff
from oracle2parquet.infrastructure.fs import apply_secure_umask
from oracle2parquet.infrastructure.logging import configure_logging
from oracle2parquet.infrastructure.signals import StopCoordinator

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_SIGNAL = 2
EXIT_DISK_FULL = 3

DEFAULT_CONFIG_PATH = Path("/etc/oracle2parquet/config.toml")


class _SpecArgumentParser(argparse.ArgumentParser):
    """ArgumentParser returning EXIT_ERROR (1) on syntax errors instead of 2."""

    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(EXIT_ERROR, f"{self.prog}: error: {message}\n")


@dataclass(frozen=True, slots=True)
class CliRuntime:
    """Optional injected runtime dependencies for testing and embedding."""

    config_loader: ConfigLoaderPort | None = None
    schema_catalog: SchemaCatalogPort | None = None
    min_max_provider: MinMaxProviderPort | None = None
    chunk_reader: ChunkReaderPort | None = None
    disk_monitor: DiskSpaceMonitorPort | None = None
    parquet_writer: ParquetWriterPort | None = None
    backoff: BackoffPort | None = None
    stop_coordinator: StopCoordinator | None = None


@dataclass(frozen=True, slots=True)
class _ResolvedPorts:
    schema_catalog: SchemaCatalogPort
    min_max_provider: MinMaxProviderPort
    chunk_reader: ChunkReaderPort
    disk_monitor: DiskSpaceMonitorPort
    parquet_writer: ParquetWriterPort
    backoff: BackoffPort
    stop_coordinator: StopCoordinator


def _register_cli_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Path to TOML configuration file (default: /etc/oracle2parquet/config.toml)",
    )
    parser.add_argument(
        "--table",
        action="append",
        default=[],
        help="Target table OWNER.TABLE (repeatable or comma-separated)",
    )
    parser.add_argument(
        "--validate",
        action="store_true",
        help="Validate configuration, schema allowlist, chunk plan, and disk space only",
    )
    parser.add_argument(
        "--reset-table",
        type=str,
        default=None,
        help="Reset SQLite state, output directory, staging, and manifest for OWNER.TABLE",
    )
    parser.add_argument(
        "--verify-count",
        action="store_true",
        help="Run optional SELECT COUNT(*) verification against Oracle",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARN", "ERROR"),
        default=None,
        help="Override configured log level",
    )
    parser.add_argument("--version", action="version", version="oracle2parquet 0.1.0")


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level CLI argument parser per SPEC.md section 6.1."""
    parser = _SpecArgumentParser(
        prog="oracle2parquet",
        description="Extract Oracle 19c tables into Snowflake-ready Apache Parquet files.",
    )
    _register_cli_arguments(parser)
    return parser


def parse_table_selectors(raw_tables: Sequence[str]) -> tuple[TableIdentifier, ...]:
    """Parse repeatable and/or comma-separated --table OWNER.TABLE arguments."""
    parsed: list[TableIdentifier] = []
    seen: set[TableIdentifier] = set()
    for item in raw_tables:
        for token in item.split(","):
            stripped = token.strip()
            if not stripped:
                continue
            ident = TableIdentifier.parse(stripped)
            if ident not in seen:
                seen.add(ident)
                parsed.append(ident)
    return tuple(parsed)


def select_target_tables(
    app_config: AppConfig, raw_tables: Sequence[str]
) -> tuple[TableConfig, ...]:
    """Select target tables from --table overrides or enabled config entries."""
    if not raw_tables:
        selected = tuple(t for t in app_config.tables if t.enabled)
        if not selected:
            raise ConfigurationError("no enabled tables found in configuration")
        return selected

    requested = parse_table_selectors(raw_tables)
    if not requested:
        raise ConfigurationError("--table argument did not specify any table identifiers")
    by_id = {t.identifier: t for t in app_config.tables}
    selected_list: list[TableConfig] = []
    for ident in requested:
        table_cfg = by_id.get(ident)
        if table_cfg is None:
            raise ConfigurationError(f"table {ident.qualified_name!r} is not defined in config")
        selected_list.append(table_cfg)
    return tuple(selected_list)


def map_exception_to_exit_code(exc: BaseException) -> int:
    """Map runtime exceptions to SPEC.md section 6.6 exit codes (1/2/3)."""
    if isinstance(exc, DiskSpaceExhaustedError):
        return EXIT_DISK_FULL
    if isinstance(exc, (ExtractionAbortedError, KeyboardInterrupt)):
        return EXIT_SIGNAL
    return EXIT_ERROR


def _required_free_bytes(app_config: AppConfig) -> int:
    return compute_required_free_bytes(
        app_config.disk_free_threshold_bytes,
        app_config.parallelism,
        app_config.max_part_bytes,
    )


@dataclass(frozen=True, slots=True)
class _OraclePortContext:
    app_config: AppConfig
    runtime: CliRuntime
    config_loader: ConfigLoaderPort
    stop_coordinator: StopCoordinator
    secrets: list[str]
    logger: logging.Logger | None = None


def _resolve_oracle_ports(
    ctx: _OraclePortContext,
) -> tuple[SchemaCatalogPort, MinMaxProviderPort, ChunkReaderPort]:
    needs_oracle = (
        ctx.runtime.schema_catalog is None
        or ctx.runtime.min_max_provider is None
        or ctx.runtime.chunk_reader is None
    )
    oracle_adapter: OracleThinAdapter | None = None
    if needs_oracle:
        creds = ctx.config_loader.load_credentials()
        ctx.secrets.append(creds.password)
        split_keys = {t.identifier: t.split_key for t in ctx.app_config.tables if t.split_key}
        table_configs = {t.identifier: t for t in ctx.app_config.tables}
        oracle_adapter = OracleThinAdapter(
            credentials=creds,
            split_keys=split_keys,
            table_configs=table_configs,
            stop_coordinator=ctx.stop_coordinator,
            logger=ctx.logger,
        )

    schema_catalog = ctx.runtime.schema_catalog or oracle_adapter
    min_max_provider = ctx.runtime.min_max_provider or oracle_adapter
    chunk_reader = ctx.runtime.chunk_reader or oracle_adapter
    if schema_catalog is None or min_max_provider is None or chunk_reader is None:
        raise ConfigurationError("failed to initialize Oracle outbound ports")
    return schema_catalog, min_max_provider, chunk_reader


def _resolve_ports(
    app_config: AppConfig,
    runtime: CliRuntime,
    config_loader: ConfigLoaderPort,
    secrets: list[str],
    logger: logging.Logger | None = None,
) -> _ResolvedPorts:
    stop_coordinator = runtime.stop_coordinator or StopCoordinator()
    disk_monitor = runtime.disk_monitor or PosixDiskSpaceMonitor()
    parquet_writer = runtime.parquet_writer or PyArrowParquetWriter(
        disk_monitor=disk_monitor,
        required_free_bytes=_required_free_bytes(app_config),
    )
    backoff = runtime.backoff or SleepBackoff(stop_coordinator.stop_event)
    schema_catalog, min_max_provider, chunk_reader = _resolve_oracle_ports(
        _OraclePortContext(
            app_config=app_config,
            runtime=runtime,
            config_loader=config_loader,
            stop_coordinator=stop_coordinator,
            secrets=secrets,
            logger=logger,
        )
    )
    return _ResolvedPorts(
        schema_catalog=schema_catalog,
        min_max_provider=min_max_provider,
        chunk_reader=chunk_reader,
        disk_monitor=disk_monitor,
        parquet_writer=parquet_writer,
        backoff=backoff,
        stop_coordinator=stop_coordinator,
    )


def _run_validate(
    app_config: AppConfig,
    tables: tuple[TableConfig, ...],
    ports: _ResolvedPorts,
    logger: logging.Logger,
) -> int:
    ports.disk_monitor.ensure_free_space(app_config.output_dir, _required_free_bytes(app_config))
    planner = PlanTableUseCase(ports.schema_catalog, ports.min_max_provider)

    with SqliteStateRepository(app_config.state_db_path) as repo:
        for table_cfg in tables:
            planned = planner.execute(
                PlanTableInput(table=table_cfg, max_chunks=app_config.max_chunks)
            )
            existing = repo.get_table_run(table_cfg.identifier)
            if existing is not None and existing.config_hash != planned.chunk_plan.config_hash:
                raise ConfigHashMismatchError(
                    f"config hash mismatch for {table_cfg.full_name}: "
                    f"persisted={existing.config_hash}, current={planned.chunk_plan.config_hash}"
                )
            if planned.chunk_plan.null_chunk is not None:
                logger.info(
                    "table %s includes IS NULL chunk (will run in separate serial phase)",
                    table_cfg.full_name,
                )
            logger.info(
                "validated table %s: %d chunk(s)",
                table_cfg.full_name,
                len(planned.chunk_plan.chunks),
            )
    return EXIT_OK


@dataclass(frozen=True, slots=True)
class _TableExtractionContext:
    app_config: AppConfig
    repo: SqliteStateRepository
    planner: PlanTableUseCase
    extract_use_case: ExtractTableUseCase
    manifest_use_case: VerifyAndPublishManifestUseCase
    verify_count: bool
    logger: logging.Logger


def _build_extract_input(
    table_cfg: TableConfig,
    planned: PlanTableOutput,
    app_config: AppConfig,
) -> ExtractTableInput:
    return ExtractTableInput(
        table=table_cfg,
        columns=planned.columns,
        arrow_schema=planned.arrow_schema,
        chunk_plan=planned.chunk_plan,
        output_dir=app_config.output_dir,
        parallelism=app_config.parallelism,
        fetch_size=app_config.effective_fetch_size(table_cfg),
        batch_rows=app_config.effective_batch_rows(table_cfg),
        max_part_rows=app_config.max_part_rows,
        max_part_bytes=app_config.max_part_bytes,
        disk_free_threshold_bytes=app_config.disk_free_threshold_bytes,
        max_retries=app_config.max_retries,
        retry_backoff_seconds=app_config.retry_backoff_seconds,
    )


def _notify_new_ready_chunks(
    ctx: _TableExtractionContext,
    table_cfg: TableConfig,
    prior_completed: set[str],
) -> None:
    for chunk_state in ctx.repo.list_chunks(table_cfg.identifier):
        if chunk_state.chunk.chunk_id not in prior_completed and chunk_state.files:
            append_ready_chunk_files(
                ctx.app_config.output_dir,
                table_cfg.identifier,
                chunk_state.chunk.chunk_id,
                chunk_state.files,
            )


def _extract_single_table(table_cfg: TableConfig, ctx: _TableExtractionContext) -> None:
    app_config = ctx.app_config
    started = time.monotonic()
    ctx.logger.info("starting table %s", table_cfg.full_name)
    planned = ctx.planner.execute(
        PlanTableInput(table=table_cfg, max_chunks=app_config.max_chunks)
    )
    prior_completed = {
        c.chunk.chunk_id
        for c in ctx.repo.list_chunks(table_cfg.identifier)
        if c.status == "completed"
    }
    extract_out = ctx.extract_use_case.execute(
        _build_extract_input(table_cfg, planned, app_config)
    )
    _notify_new_ready_chunks(ctx, table_cfg, prior_completed)
    manifest_out = ctx.manifest_use_case.execute(
        VerifyAndPublishManifestInput(
            table=table_cfg,
            output_dir=app_config.output_dir,
            verify_count=ctx.verify_count,
        )
    )
    elapsed = time.monotonic() - started
    ctx.logger.info(
        "completed table %s: rows=%d skipped=%d elapsed=%.2fs manifest=%s",
        table_cfg.full_name,
        extract_out.total_rows,
        extract_out.skipped_chunks,
        elapsed,
        manifest_out.manifest_path,
    )
    verification = manifest_out.manifest.verification
    if verification.verify_count_executed:
        ctx.logger.info(
            "verify_count db_count=%s min_max_matched=%s",
            verification.db_count,
            verification.min_max_matched,
        )


def _build_extraction_context(
    app_config: AppConfig,
    repo: SqliteStateRepository,
    ports: _ResolvedPorts,
    verify_count: bool,
    logger: logging.Logger,
) -> _TableExtractionContext:
    return _TableExtractionContext(
        app_config=app_config,
        repo=repo,
        planner=PlanTableUseCase(ports.schema_catalog, ports.min_max_provider),
        extract_use_case=ExtractTableUseCase(
            ExtractTableDeps(
                state_repo=repo,
                chunk_reader=ports.chunk_reader,
                parquet_writer=ports.parquet_writer,
                disk_monitor=ports.disk_monitor,
                backoff=ports.backoff,
                stop_controller=ports.stop_coordinator,
                chunk_cleaner=FsChunkCleaner(),
                logger=logger,
            )
        ),
        manifest_use_case=VerifyAndPublishManifestUseCase(
            state_repository=repo,
            min_max_provider=ports.min_max_provider,
            chunk_reader=ports.chunk_reader,
        ),
        verify_count=verify_count,
        logger=logger,
    )


def _run_extract(
    app_config: AppConfig,
    tables: tuple[TableConfig, ...],
    ports: _ResolvedPorts,
    verify_count: bool,
    logger: logging.Logger,
) -> int:
    run_started = time.monotonic()
    ports.disk_monitor.ensure_free_space(app_config.output_dir, _required_free_bytes(app_config))
    restore_signals = ports.stop_coordinator.install_signal_handlers()
    try:
        with SqliteStateRepository(app_config.state_db_path) as repo:
            ctx = _build_extraction_context(app_config, repo, ports, verify_count, logger)
            for table_cfg in tables:
                _extract_single_table(table_cfg, ctx)
    finally:
        restore_signals()
    total_elapsed = time.monotonic() - run_started
    logger.info("completed extraction: tables=%d elapsed=%.2fs", len(tables), total_elapsed)
    return EXIT_OK


def _execute_cli(
    args: argparse.Namespace,
    runtime: CliRuntime,
    config_loader: ConfigLoaderPort,
    active_logger: list[logging.Logger],
) -> int:
    app_config = config_loader.load_app_config(args.config)
    log_level = args.log_level or app_config.log_level
    secrets: list[str] = []
    active_logger[0] = configure_logging(
        level=log_level,
        log_file=app_config.log_file,
        secrets=secrets,
        max_bytes=app_config.log_max_bytes,
        backup_count=app_config.log_backup_count,
    )

    if args.reset_table is not None:
        target = TableIdentifier.parse(args.reset_table)
        with SqliteStateRepository(app_config.state_db_path) as repo:
            repo.reset_table(target, app_config.output_dir)
        active_logger[0].info("reset table %s completed", target.qualified_name)
        return EXIT_OK

    tables = select_target_tables(app_config, args.table)
    ports = _resolve_ports(app_config, runtime, config_loader, secrets, logger=active_logger[0])
    if secrets:
        active_logger[0] = configure_logging(
            level=log_level,
            log_file=app_config.log_file,
            secrets=secrets,
            max_bytes=app_config.log_max_bytes,
            backup_count=app_config.log_backup_count,
        )
    if args.validate:
        return _run_validate(app_config, tables, ports, active_logger[0])
    return _run_extract(app_config, tables, ports, args.verify_count, active_logger[0])


def main(
    argv: Sequence[str] | None = None,
    runtime: CliRuntime | None = None,
) -> int:
    """Run CLI entrypoint and return SPEC.md-compliant exit code (0/1/2/3)."""
    apply_secure_umask()
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        if exc.code in (0, None):
            raise
        return EXIT_ERROR

    effective_runtime = runtime or CliRuntime()
    config_loader = effective_runtime.config_loader or TomlConfigLoader()
    active_logger = [configure_logging(level=args.log_level or "INFO")]
    try:
        return _execute_cli(args, effective_runtime, config_loader, active_logger)
    except BaseException as exc:
        if isinstance(exc, SystemExit):
            raise
        code = map_exception_to_exit_code(exc)
        active_logger[0].error(
            "execution failed (exit=%d): %s",
            code,
            exc,
            exc_info=active_logger[0].isEnabledFor(logging.DEBUG),
        )
        return code


if __name__ == "__main__":
    raise SystemExit(main())
