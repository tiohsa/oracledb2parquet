"""Behavior tests for structured logging and secret redaction."""

from __future__ import annotations

import io
from pathlib import Path

import pytest

from oracle2parquet.infrastructure.logging import configure_logging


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
