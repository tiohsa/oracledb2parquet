"""Single-command deterministic verification runner for oracle2parquet."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FEATURE_MAP_PATH = ROOT / "verification" / "feature-map.json"


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Structured result for a single verification gate."""

    name: str
    command: str
    status: str
    exit_code: int
    duration_ms: int
    stdout_tail: str
    stderr_tail: str


def _run_step(name: str, command: list[str]) -> CheckResult:
    start = time.monotonic()
    proc = subprocess.run(
        command,
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    duration_ms = int((time.monotonic() - start) * 1000)
    return CheckResult(
        name=name,
        command=" ".join(command),
        status="passed" if proc.returncode == 0 else "failed",
        exit_code=proc.returncode,
        duration_ms=duration_ms,
        stdout_tail=proc.stdout[-2000:],
        stderr_tail=proc.stderr[-2000:],
    )


def main() -> int:
    """Run all static, architectural, test, and runtime smoke checks."""
    start_all = time.monotonic()
    results: list[CheckResult] = []
    overall_passed = True

    if not FEATURE_MAP_PATH.exists():
        overall_passed = False
        results.append(
            CheckResult(
                name="feature-map-check",
                command="exists(verification/feature-map.json)",
                status="failed",
                exit_code=1,
                duration_ms=0,
                stdout_tail="",
                stderr_tail="Missing verification/feature-map.json",
            )
        )

    py = sys.executable
    steps: list[tuple[str, list[str]]] = [
        ("ruff-lint", [py, "-m", "ruff", "check", "src", "tests", "verification"]),
        ("mypy-strict", [py, "-m", "mypy", "src", "tests", "verification"]),
        ("import-linter", [py, "-m", "importlinter.cli", "lint-imports"]),
        ("ast-and-suppression-guardrails", [py, "verification/check_guardrails.py"]),
        ("pytest-suite", [py, "-m", "pytest", "--cov=oracle2parquet", "--cov-report=term-missing"]),
        ("cli-smoke", [py, "-m", "oracle2parquet.adapters.inbound.cli", "--version"]),
    ]

    for name, cmd in steps:
        res = _run_step(name, cmd)
        results.append(res)
        if res.status != "passed":
            overall_passed = False
            if os.environ.get("VERIFY_FAIL_FAST") == "1":
                break

    report = {
        "status": "passed" if overall_passed else "failed",
        "totalDurationMs": int((time.monotonic() - start_all) * 1000),
        "timestamp": datetime.now(tz=UTC).isoformat(),
        "checks": [asdict(r) for r in results],
    }
    print(json.dumps(report, indent=2))
    return 0 if overall_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
