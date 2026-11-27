"""Structured logging configuration with secret redaction for messages and tracebacks."""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import TextIO

REDACTED = "[REDACTED]"

_LEVEL_MAP: dict[str, int] = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARN": logging.WARNING,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
}


def _normalize_secrets(secrets: Iterable[str]) -> tuple[str, ...]:
    """Deduplicate non-empty secrets and sort longest-first to prevent partial redaction."""
    return tuple(sorted({s for s in secrets if s}, key=len, reverse=True))


def _apply_redaction(text: str, ordered_secrets: Iterable[str]) -> str:
    sanitized = text
    for secret in ordered_secrets:
        sanitized = sanitized.replace(secret, REDACTED)
    return sanitized


def redact_secrets(text: str, secrets: Iterable[str]) -> str:
    """Replace all non-empty secret values in *text* with [REDACTED]."""
    return _apply_redaction(text, _normalize_secrets(secrets))


class SecretRedactingFormatter(logging.Formatter):
    """Log formatter that redacts registered secrets in messages and exception tracebacks."""

    converter = staticmethod(time.gmtime)

    def __init__(self, secrets: Sequence[str] = ()) -> None:
        super().__init__(
            fmt="%(asctime)sZ %(levelname)s %(name)s %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
        self._secrets = _normalize_secrets(secrets)

    def format(self, record: logging.LogRecord) -> str:
        rendered = super().format(record)
        return _apply_redaction(rendered, self._secrets)


def configure_logging(
    level: str = "INFO",
    log_file: Path | None = None,
    secrets: Sequence[str] = (),
    logger_name: str = "oracle2parquet",
    stream: TextIO | None = None,
) -> logging.Logger:
    """Configure a structured logger writing to stdout and an optional log file."""
    numeric_level = _LEVEL_MAP.get(level.upper())
    if numeric_level is None:
        raise ValueError(f"unsupported log level: {level!r}")

    logger = logging.getLogger(logger_name)
    for existing in list(logger.handlers):
        logger.removeHandler(existing)
        existing.close()

    logger.setLevel(numeric_level)
    logger.propagate = False
    formatter = SecretRedactingFormatter(secrets=secrets)

    stream_handler = logging.StreamHandler(stream if stream is not None else sys.stdout)
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger
