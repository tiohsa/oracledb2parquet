"""CLI inbound adapter for oracle2parquet."""

import argparse
from collections.abc import Sequence

EXIT_OK = 0
EXIT_ERROR = 1


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="oracle2parquet",
        description="Extract Oracle 19c tables into Snowflake-ready Apache Parquet files.",
    )
    parser.add_argument("--version", action="version", version="oracle2parquet 0.1.0")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run CLI entrypoint and return SPEC.md-compliant exit code."""
    parser = build_parser()
    parser.parse_args(argv)
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
