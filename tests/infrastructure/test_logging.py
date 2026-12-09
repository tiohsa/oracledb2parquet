"""Behavior tests for structured logging and secret redaction."""

from __future__ import annotations

import io
import logging
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from oracle2parquet.infrastructure.logging import (
    SecretRedactingFormatter,
    TimestampedRotatingFileHandler,
    configure_logging,
    redact_secrets,
)


def test_redacts_secrets_in_debug_messages_and_exception_tracebacks(tmp_path: Path) -> None:
    stream = io.StringIO()
    log_file = tmp_path / "logs" / "extract.log"
    secret = "S3cr3t!Pass#2026"
    logger = configure_logging(
        level="DEBUG",
        log_file=log_file,
        secrets=(secret,),
        logger_name="oracle2parquet.test.redaction",
        stream=stream,
    )

    logger.debug("connecting with password=%s", secret)
    try:
        raise RuntimeError(f"auth failed for {secret}")
    except RuntimeError:
        logger.exception("connection error")

    stdout_text = stream.getvalue()
    file_text = log_file.read_text(encoding="utf-8")

    assert secret not in stdout_text
    assert secret not in file_text
    assert "[REDACTED]" in stdout_text
    assert "RuntimeError: auth failed for [REDACTED]" in file_text


def test_accepts_warn_level_and_rejects_unknown_level() -> None:
    stream = io.StringIO()
    logger = configure_logging(
        level="WARN",
        logger_name="oracle2parquet.test.levels",
        stream=stream,
    )
    logger.info("ignored info")
    logger.warning("visible warning")

    assert "ignored info" not in stream.getvalue()
    assert "visible warning" in stream.getvalue()
    with pytest.raises(ValueError, match="unsupported log level"):
        configure_logging(level="TRACE", logger_name="oracle2parquet.test.invalid")


def test_redact_secrets_sorts_longest_first_and_ignores_empty_strings() -> None:
    text = "token=secret_full prefix=secret"
    result = redact_secrets(text, ("", "secret", "secret_full", "secret"))

    assert result == "token=[REDACTED] prefix=[REDACTED]"
    assert "_full" not in result


def test_reconfiguring_same_logger_closes_existing_handlers() -> None:
    class _TrackingHandler(logging.Handler):
        def __init__(self) -> None:
            super().__init__()
            self.closed = False

        def emit(self, record: logging.LogRecord) -> None:
            return

        def close(self) -> None:
            self.closed = True
            super().close()

    logger_name = "oracle2parquet.test.reconfigure"
    first_logger = configure_logging(logger_name=logger_name, stream=io.StringIO())
    tracker = _TrackingHandler()
    first_logger.addHandler(tracker)

    second_logger = configure_logging(logger_name=logger_name, stream=io.StringIO())

    assert tracker.closed is True
    assert len(second_logger.handlers) == 1


def _build_handler_logger(
    logger_name: str,
    handler: TimestampedRotatingFileHandler,
    secrets: tuple[str, ...] = (),
) -> logging.Logger:
    logger = logging.getLogger(logger_name)
    for existing in list(logger.handlers):
        logger.removeHandler(existing)
        existing.close()
    logger.setLevel(logging.INFO)
    logger.propagate = False
    handler.setFormatter(SecretRedactingFormatter(secrets=secrets))
    logger.addHandler(handler)
    return logger


def test_rotates_to_local_timestamp_when_size_exceeded(tmp_path: Path) -> None:
    log_file = tmp_path / "extract.log"
    fixed_dt = datetime(2026, 12, 10, 0, 31, 10)
    handler = TimestampedRotatingFileHandler(
        log_file, max_bytes=45, backup_count=3, now_fn=lambda: fixed_dt
    )
    logger = _build_handler_logger("oracle2parquet.test.rotate.ts", handler)

    logger.info("first-payload-exceeds-after-second")
    logger.info("second-utf8-日本語メッセージ")
    handler.close()

    backup = tmp_path / "extract.log.20261210003110"
    assert backup.is_file()
    assert "first-payload-exceeds-after-second" in backup.read_text(encoding="utf-8")
    assert "second-utf8-日本語メッセージ" in log_file.read_text(encoding="utf-8")


def test_same_second_rollover_adds_sequence_without_overwrite(tmp_path: Path) -> None:
    log_file = tmp_path / "extract.log"
    fixed_dt = datetime(2026, 12, 10, 0, 31, 10)
    handler = TimestampedRotatingFileHandler(
        log_file, max_bytes=40, backup_count=5, now_fn=lambda: fixed_dt
    )
    logger = _build_handler_logger("oracle2parquet.test.rotate.seq", handler)

    logger.info("msg-one-0000000000")
    logger.info("msg-two-0000000000")
    logger.info("msg-three-00000000")
    handler.close()

    first_bak = tmp_path / "extract.log.20261210003110"
    second_bak = tmp_path / "extract.log.20261210003110.1"
    assert "msg-one" in first_bak.read_text(encoding="utf-8")
    assert "msg-two" in second_bak.read_text(encoding="utf-8")
    assert "msg-three" in log_file.read_text(encoding="utf-8")


def test_same_second_pruning_retains_newest_backups(tmp_path: Path) -> None:
    log_file = tmp_path / "extract.log"
    fixed_dt = datetime(2026, 12, 10, 0, 31, 10)
    handler = TimestampedRotatingFileHandler(
        log_file, max_bytes=40, backup_count=2, now_fn=lambda: fixed_dt
    )
    logger = _build_handler_logger("oracle2parquet.test.rotate.same_sec_prune", handler)
    for idx in range(1, 6):
        logger.info("msg-%d-000000000000", idx)
    handler.close()

    backups = sorted(p.name for p in tmp_path.glob("extract.log.20261210003110*"))
    assert backups == ["extract.log.20261210003110.2", "extract.log.20261210003110.3"]
    assert "msg-3" in (tmp_path / backups[0]).read_text(encoding="utf-8")
    assert "msg-4" in (tmp_path / backups[1]).read_text(encoding="utf-8")
    assert "msg-5" in log_file.read_text(encoding="utf-8")


def test_prunes_oldest_backups_and_preserves_unrelated_files(tmp_path: Path) -> None:
    log_file = tmp_path / "extract.log"
    unrelated = tmp_path / "unrelated.log"
    similar = tmp_path / "extract.log.bak"
    unrelated.write_text("keep", encoding="utf-8")
    similar.write_text("keep-bak", encoding="utf-8")
    ticks = iter(datetime(2026, 12, 10, 0, 0, 0) + timedelta(seconds=i) for i in range(10))
    handler = TimestampedRotatingFileHandler(
        log_file, max_bytes=40, backup_count=2, now_fn=lambda: next(ticks)
    )
    logger = _build_handler_logger("oracle2parquet.test.rotate.prune", handler)
    for idx in range(5):
        logger.info("entry-%d-00000000000", idx)
    handler.close()

    backups = sorted(p.name for p in tmp_path.glob("extract.log.2026*"))
    assert len(backups) == 2
    assert backups == ["extract.log.20261210000002", "extract.log.20261210000003"]
    assert unrelated.read_text(encoding="utf-8") == "keep"
    assert similar.read_text(encoding="utf-8") == "keep-bak"


def test_disables_rotation_when_max_bytes_is_zero(tmp_path: Path) -> None:
    log_file = tmp_path / "extract.log"
    logger = configure_logging(
        log_file=log_file,
        max_bytes=0,
        backup_count=0,
        logger_name="oracle2parquet.test.rotate.disabled",
        stream=io.StringIO(),
    )
    logger.info("line-one-0000000000")
    logger.info("line-two-0000000000")

    files = sorted(p.name for p in tmp_path.iterdir())
    assert files == ["extract.log"]
    assert "line-one" in log_file.read_text(encoding="utf-8")
    assert "line-two" in log_file.read_text(encoding="utf-8")


def test_redacts_secrets_across_active_and_rotated_files(tmp_path: Path) -> None:
    log_file = tmp_path / "extract.log"
    secret = "TopSecret#Rot2026"
    logger = configure_logging(
        log_file=log_file,
        secrets=(secret,),
        max_bytes=60,
        backup_count=4,
        logger_name="oracle2parquet.test.rotate.redact",
        stream=io.StringIO(),
    )
    for idx in range(4):
        logger.info("attempt-%d pw=%s", idx, secret)

    all_files = [p for p in tmp_path.iterdir() if p.is_file()]
    assert len(all_files) >= 2
    assert all(secret not in p.read_text(encoding="utf-8") for p in all_files)
    assert all("[REDACTED]" in p.read_text(encoding="utf-8") for p in all_files)


def test_configure_logging_without_log_file_creates_no_files(tmp_path: Path) -> None:
    stream = io.StringIO()
    logger = configure_logging(
        log_file=None,
        max_bytes=100,
        backup_count=2,
        logger_name="oracle2parquet.test.rotate.nofile",
        stream=stream,
    )
    logger.info("stdout only")

    assert "stdout only" in stream.getvalue()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("max_bytes", "backup_count", "expected_match"),
    [
        (-1, 1, "max_bytes must be a non-negative integer"),
        (True, 1, "max_bytes must be a non-negative integer"),
        (100, -1, "backup_count must be a non-negative integer"),
        (100, False, "backup_count must be a non-negative integer"),
        (100, 0, "backup_count must be at least 1 when max_bytes > 0"),
    ],
)
def test_configure_logging_rejects_invalid_rotation_args(
    max_bytes: int, backup_count: int, expected_match: str
) -> None:
    with pytest.raises(ValueError, match=expected_match):
        configure_logging(
            logger_name="oracle2parquet.test.rotate.invalid",
            max_bytes=max_bytes,
            backup_count=backup_count,
        )
