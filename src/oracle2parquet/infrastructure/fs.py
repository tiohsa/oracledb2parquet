"""Low-level POSIX filesystem helpers for atomic writes, fsync, and disk checks."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

SECURE_UMASK = 0o027
PRIVATE_FILE_MODE = 0o600


def _nearest_existing_ancestor(path: Path) -> Path:
    target = path.resolve()
    while not target.exists():
        parent = target.parent
        if parent == target:
            break
        target = parent
    return target


def get_free_bytes(path: Path) -> int:
    """Return available unprivileged bytes on the filesystem containing *path*.

    If *path* does not yet exist, walks up to the nearest existing ancestor.
    """
    stat = os.statvfs(_nearest_existing_ancestor(path))
    return int(stat.f_bavail * stat.f_frsize)


def get_filesystem_space(path: Path) -> tuple[int, int]:
    """Return (total_bytes, available_bytes) on the filesystem containing *path*."""
    stat = os.statvfs(_nearest_existing_ancestor(path))
    return int(stat.f_blocks * stat.f_frsize), int(stat.f_bavail * stat.f_frsize)


def next_backup_path(path: Path) -> Path:
    """Return an unused backup path (<name>.bak, then <name>.bak1, <name>.bak2, ...)."""
    candidate = path.with_name(f"{path.name}.bak")
    if not candidate.exists():
        return candidate
    index = 1
    while True:
        numbered = path.with_name(f"{path.name}.bak{index}")
        if not numbered.exists():
            return numbered
        index += 1


def atomic_write_text_with_backup(path: Path, content: str, max_mode: int = 0o640) -> Path:
    """Back up *path* and atomically replace it with *content*, preserving restricted mode."""
    if path.exists():
        target_mode = (path.stat().st_mode & 0o777) & max_mode
        backup_path = next_backup_path(path)
        backup_path.write_bytes(path.read_bytes())
        os.chmod(backup_path, target_mode)
        fsync_file(backup_path)
    else:
        target_mode = max_mode
        backup_path = next_backup_path(path)

    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    try:
        tmp_path.write_bytes(content.encode("utf-8"))
        os.chmod(tmp_path, target_mode)
        fsync_file(tmp_path)
        atomic_replace(tmp_path, path)
        fsync_dir(path.parent)
    except BaseException:
        unlink_if_exists(tmp_path)
        raise
    return backup_path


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
