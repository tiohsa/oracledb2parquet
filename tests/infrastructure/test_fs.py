"""Behavior tests for low-level POSIX filesystem helpers."""

from __future__ import annotations

import stat
from pathlib import Path

from oracle2parquet.infrastructure.fs import (
    apply_secure_umask,
    atomic_replace,
    atomic_write_text_with_backup,
    fsync_dir,
    fsync_file,
    get_filesystem_space,
    get_free_bytes,
    next_backup_path,
    remove_tree_if_exists,
    restrict_file_mode,
    unlink_if_exists,
)


def test_get_free_bytes_for_existing_and_nonexistent_child_path(tmp_path: Path) -> None:
    existing_free = get_free_bytes(tmp_path)
    nested_missing = tmp_path / "missing" / "deep" / "output.parquet"

    missing_free = get_free_bytes(nested_missing)

    assert existing_free > 0
    assert missing_free > 0


def test_fsync_file_and_dir_succeed_on_existing_paths(tmp_path: Path) -> None:
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")

    fsync_file(target)
    fsync_dir(tmp_path)

    assert target.read_bytes() == b"payload"


def test_atomic_replace_overwrites_destination_and_removes_source(tmp_path: Path) -> None:
    src = tmp_path / "part.parquet.tmp"
    dst = tmp_path / "part.parquet"
    src.write_text("new-content", encoding="utf-8")
    dst.write_text("old-content", encoding="utf-8")

    atomic_replace(src, dst)

    assert not src.exists()
    assert dst.read_text(encoding="utf-8") == "new-content"


def test_apply_secure_umask_sets_and_returns_previous_mask() -> None:
    original = apply_secure_umask(0o027)
    try:
        previous = apply_secure_umask(0o077)
        assert previous == 0o027
    finally:
        apply_secure_umask(original)


def test_restrict_file_mode_sets_private_permissions(tmp_path: Path) -> None:
    target = tmp_path / "state.db"
    target.write_text("db", encoding="utf-8")
    target.chmod(0o644)

    restrict_file_mode(target)
    assert stat.S_IMODE(target.stat().st_mode) == 0o600

    restrict_file_mode(target, mode=0o640)
    assert stat.S_IMODE(target.stat().st_mode) == 0o640


def test_remove_tree_if_exists_is_idempotent(tmp_path: Path) -> None:
    tree = tmp_path / "staging"
    nested = tree / "chunk_1"
    nested.mkdir(parents=True)
    (nested / "part.tmp").write_text("tmp", encoding="utf-8")

    remove_tree_if_exists(tree)
    assert not tree.exists()

    remove_tree_if_exists(tree)
    assert not tree.exists()


def test_unlink_if_exists_is_idempotent(tmp_path: Path) -> None:
    target = tmp_path / "orphan.tmp"
    target.write_text("x", encoding="utf-8")

    unlink_if_exists(target)
    assert not target.exists()

    unlink_if_exists(target)
    assert not target.exists()


def test_get_filesystem_space_and_sequential_backups(tmp_path: Path) -> None:
    total, avail = get_filesystem_space(tmp_path / "missing_sub")
    cfg = tmp_path / "config.toml"
    cfg.write_text("v0", encoding="utf-8")
    cfg.chmod(0o644)

    bak0 = atomic_write_text_with_backup(cfg, "v1")
    bak1 = atomic_write_text_with_backup(cfg, "v2")
    bak2 = next_backup_path(cfg)

    assert total >= avail > 0
    assert (bak0.name, bak1.name, bak2.name) == (
        "config.toml.bak",
        "config.toml.bak1",
        "config.toml.bak2",
    )
    assert (bak0.read_text(encoding="utf-8"), cfg.read_text(encoding="utf-8")) == ("v0", "v2")
    assert stat.S_IMODE(cfg.stat().st_mode) == 0o640
