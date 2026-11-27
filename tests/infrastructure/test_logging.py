"""Behavior tests for structured logging and secret redaction."""

from __future__ import annotations

import io
import logging
from pathlib import Path

import pytest

from oracle2parquet.infrastructure.logging import configure_logging, redact_secrets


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
