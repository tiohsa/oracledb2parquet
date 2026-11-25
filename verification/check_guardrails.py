"""Deterministic AST and suppression-comment guardrails for product and test code."""

from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC_ROOT = ROOT / "src" / "oracle2parquet"
TESTS_ROOT = ROOT / "tests"

SUPPRESSION_RE = re.compile(
    r"#\s*(type:\s*ignore|noqa\b|ruff:\s*noqa\b|pylint:\s*disable\b)",
    re.IGNORECASE,
)
MAX_TEST_LINES = 40
MAX_TEST_ASSERTS = 5


def _iter_py_files(base: Path) -> list[Path]:
    if not base.exists():
        return []
    return sorted(p for p in base.rglob("*.py") if "__pycache__" not in p.parts)


def _check_suppressions(path: Path, violations: list[str]) -> None:
    rel = path.relative_to(ROOT)
    infra_prefix = Path("src/oracle2parquet/infrastructure")
    if rel.is_relative_to(infra_prefix):
        return
    for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if SUPPRESSION_RE.search(line):
            violations.append(
                f"{rel}:{lineno}: lint/type suppression comment is forbidden "
                "outside infrastructure/"
            )


def _check_internal_imports_in_tests(path: Path, tree: ast.AST, violations: list[str]) -> None:
    rel = path.relative_to(ROOT)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if ".internal" in alias.name:
                    violations.append(
                        f"{rel}:{node.lineno}: tests must not import internal module "
                        f"{alias.name!r}; test through the feature public __init__.py"
                    )
        elif isinstance(node, ast.ImportFrom) and node.module and ".internal" in node.module:
            violations.append(
                f"{rel}:{node.lineno}: tests must not import internal module {node.module!r}; "
                "test through the feature public __init__.py"
            )


def _check_internal_mocking_in_tests(path: Path, tree: ast.AST, violations: list[str]) -> None:
    rel = path.relative_to(ROOT)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for arg in node.args:
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    target = arg.value
                    if target.startswith(
                        ("oracle2parquet.domain.", "oracle2parquet.application.")
                    ):
                        violations.append(
                            f"{rel}:{node.lineno}: do not patch internal domain/application target "
                            f"{target!r}; inject a port double from adapters/outbound/"
                        )


def _check_test_size_and_asserts(path: Path, tree: ast.AST, violations: list[str]) -> None:
    rel = path.relative_to(ROOT)
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith(
            "test_"
        ):
            end_lineno = node.end_lineno or node.lineno
            line_count = end_lineno - node.lineno + 1
            if line_count > MAX_TEST_LINES:
                violations.append(
                    f"{rel}:{node.lineno}: test {node.name!r} is {line_count} lines "
                    f"(max {MAX_TEST_LINES}); split into focused behavior tests"
                )
            assert_count = sum(1 for child in ast.walk(node) if isinstance(child, ast.Assert))
            if assert_count > MAX_TEST_ASSERTS:
                violations.append(
                    f"{rel}:{node.lineno}: test {node.name!r} has {assert_count} assert statements "
                    f"(max {MAX_TEST_ASSERTS}); keep each test focused"
                )


def run_checks() -> list[str]:
    """Run all AST and suppression guardrails and return violation messages."""
    violations: list[str] = []
    for path in _iter_py_files(SRC_ROOT):
        _check_suppressions(path, violations)

    for path in _iter_py_files(TESTS_ROOT):
        _check_suppressions(path, violations)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        _check_internal_imports_in_tests(path, tree, violations)
        _check_internal_mocking_in_tests(path, tree, violations)
        _check_test_size_and_asserts(path, tree, violations)

    return violations


def main() -> int:
    """CLI entrypoint for guardrail checks."""
    violations = run_checks()
    if violations:
        for item in violations:
            print(item, file=sys.stderr)
        return 1
    print("All AST and anti-suppression guardrails passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
