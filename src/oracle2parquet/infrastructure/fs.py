"""Low-level POSIX filesystem helpers for atomic writes, fsync, and disk checks."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

SECURE_UMASK = 0o027
PRIVATE_FILE_MODE = 0o600


def get_free_bytes(path: Path) -> int:
    """Return available unprivileged bytes on the filesystem containing *path*.

    If *path* does not yet exist, walks up to the nearest existing ancestor.
    """
    target = path.resolve()
    while not target.exists():
        parent = target.parent
        if parent == target:
            break
        target = parent
    stat = os.statvfs(target)
    return int(stat.f_bavail * stat.f_frsize)


def _fsync_path(path: Path, flags: int) -> None:
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_file(path: Path) -> None:
    """Flush file data and metadata to durable storage."""
    _fsync_path(path, os.O_RDONLY)


def fsync_dir(path: Path) -> None:
    """Flush directory entry updates to durable storage."""
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    _fsync_path(path, flags)


def atomic_replace(src: Path, dst: Path) -> None:
    """Atomically move *src* to *dst* within the same filesystem."""
    os.replace(src, dst)


def apply_secure_umask(mask: int = SECURE_UMASK) -> int:
    """Apply restrictive process umask (default 027 -> 0640 files / 0750 dirs)."""
    return os.umask(mask)


def restrict_file_mode(path: Path, mode: int = PRIVATE_FILE_MODE) -> None:
    """Restrict file permissions (e.g., 0600 for SQLite state DB)."""
    os.chmod(path, mode)


def remove_tree_if_exists(path: Path) -> None:
    """Remove a directory tree if it exists."""
    if path.exists():
        shutil.rmtree(path)


def unlink_if_exists(path: Path) -> None:
    """Remove a single file if it exists."""
    path.unlink(missing_ok=True)
