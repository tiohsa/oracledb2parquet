"""Tests for CLI inbound adapter."""

import pytest

from oracle2parquet.adapters.inbound.cli import EXIT_OK, main


def test_cli_help_exits_cleanly() -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["--help"])
    assert exc_info.value.code == EXIT_OK


def test_cli_default_invocation_returns_zero() -> None:
    assert main([]) == EXIT_OK
