"""Structured logging configuration with secret redaction for messages and tracebacks."""

from __future__ import annotations

import logging
import logging.handlers
import os
import re
import sys
import time
from collections.abc import Callable, Iterable, Sequence
from datetime import datetime
from pathlib import Path
from typing import TextIO, TypeGuard

from oracle2parquet.domain.config import DEFAULT_LOG_BACKUP_COUNT, DEFAULT_LOG_MAX_BYTES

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


def _is_strict_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_rotation_args(max_bytes: int, backup_count: int) -> None:
    if not _is_strict_int(max_bytes) or max_bytes < 0:
        raise ValueError("max_bytes must be a non-negative integer")
    if not _is_strict_int(backup_count) or backup_count < 0:
        raise ValueError("backup_count must be a non-negative integer")
    if max_bytes > 0 and backup_count == 0:
        raise ValueError("backup_count must be at least 1 when max_bytes > 0")


class TimestampedRotatingFileHandler(logging.handlers.RotatingFileHandler):
    """Size-based rotating file handler naming backups with local YYYYMMDDHHMMSS."""

    def __init__(
        self,
        filename: Path | str,
        *,
        max_bytes: int = DEFAULT_LOG_MAX_BYTES,
        backup_count: int = DEFAULT_LOG_BACKUP_COUNT,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        _validate_rotation_args(max_bytes, backup_count)
        super().__init__(
            filename=filename,
            mode="a",
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        self._now_fn = now_fn or datetime.now

    def _next_backup_path(self) -> Path:
        base_path = Path(self.baseFilename)
        stamp = self._now_fn().strftime("%Y%m%d%H%M%S")
        pattern = re.compile(rf"^{re.escape(base_path.name)}\.{stamp}(?:\.(\d+))?$")
        max_seq: int | None = None
        for entry in base_path.parent.iterdir():
            match = pattern.match(entry.name)
            if match is None:
                continue
            seq = int(match.group(1)) if match.group(1) is not None else 0
            max_seq = seq if max_seq is None else max(max_seq, seq)
        if max_seq is None:
            return base_path.parent / f"{base_path.name}.{stamp}"
        return base_path.parent / f"{base_path.name}.{stamp}.{max_seq + 1}"

    def _prune_old_backups(self) -> None:
        base_path = Path(self.baseFilename)
        pattern = re.compile(rf"^{re.escape(base_path.name)}\.(\d{{14}})(?:\.(\d+))?$")
        matched: list[tuple[tuple[str, int], Path]] = []
        for entry in base_path.parent.iterdir():
            if entry.is_symlink() or not entry.is_file():
                continue
            match = pattern.match(entry.name)
            if match is None:
                continue
            seq = int(match.group(2)) if match.group(2) is not None else 0
            matched.append(((match.group(1), seq), entry))
        if len(matched) <= self.backupCount:
            return
        matched.sort(key=lambda item: item[0])
        excess = len(matched) - self.backupCount
        for _, old_path in matched[:excess]:
            old_path.unlink(missing_ok=True)

    def doRollover(self) -> None:
        """Rotate active log to a local-timestamped backup and prune excess generations."""
        if self.stream:
            self.stream.close()
            self.stream = None
        if self.backupCount > 0 and os.path.exists(self.baseFilename):
            self.rotate(self.baseFilename, str(self._next_backup_path()))
            self._prune_old_backups()
        if not self.delay:
            self.stream = self._open()


def _build_file_handler(
    log_file: Path,
    max_bytes: int,
    backup_count: int,
    formatter: logging.Formatter,
) -> logging.Handler:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    if max_bytes == 0:
        handler: logging.Handler = logging.FileHandler(log_file, encoding="utf-8")
    else:
        handler = TimestampedRotatingFileHandler(
            log_file,
            max_bytes=max_bytes,
            backup_count=backup_count,
        )
    handler.setFormatter(formatter)
    return handler


def configure_logging(  # noqa: PLR0913
    level: str = "INFO",
    log_file: Path | None = None,
    secrets: Sequence[str] = (),
    logger_name: str = "oracle2parquet",
    stream: TextIO | None = None,
    *,
    max_bytes: int = DEFAULT_LOG_MAX_BYTES,
    backup_count: int = DEFAULT_LOG_BACKUP_COUNT,
) -> logging.Logger:
    """Configure a structured logger writing to stdout and an optional rotating log file."""
    numeric_level = _LEVEL_MAP.get(level.upper())
    if numeric_level is None:
        raise ValueError(f"unsupported log level: {level!r}")
    _validate_rotation_args(max_bytes, backup_count)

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
        logger.addHandler(_build_file_handler(log_file, max_bytes, backup_count, formatter))

    return logger
