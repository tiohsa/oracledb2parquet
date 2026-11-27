---
title: Prevent AI Coding Agent Test Anti-Patterns
impact: CRITICAL
tags:
  - testing
  - quality
  - anti-patterns
---

# Prevent AI Coding Agent Test Anti-Patterns

Tests must verify observable behavior against `docs/SPEC.md` contracts rather than mirroring implementation details or relying on hollow assertions and excessive mocks. Ruff (`PT` rules) and `verification/check_guardrails.py` enforce these constraints in CI.

## 1. No Tautological Tests or Private Internal Imports

Test through the feature's public entrypoint (`__init__.py` or inbound adapter), never by importing `internal/*` or duplicating internal formulas to compute expected values.

**Incorrect:**
```python
from oracle2parquet.application._reference_example.internal.validate_table import (
    ValidateTableUseCase,
)
```

**Correct:**
```python
from oracle2parquet.application._reference_example import (
    ValidateTableInput,
    ValidateTableUseCase,
)
```

## 2. No Excessive Mocking of Internal Modules

Only stub external I/O boundaries (`adapters/outbound/`, network, clock). Never use `unittest.mock.patch` on `oracle2parquet.domain.*` or `oracle2parquet.application.*`.

**Incorrect:**
```python
from unittest.mock import patch

def test_validates_table() -> None:
    with patch("oracle2parquet.domain.reference_example.map_oracle_column_type") as mock_map:
        mock_map.return_value = "int64"
```

**Correct:**
```python
from oracle2parquet.adapters.outbound.in_memory_schema_catalog import InMemorySchemaCatalog
from oracle2parquet.application._reference_example import ValidateTableInput, ValidateTableUseCase
from oracle2parquet.domain.reference_example import ColumnSpec

def test_maps_number_to_int64() -> None:
    catalog = InMemorySchemaCatalog({"ORDERS": (ColumnSpec("ID", "NUMBER", 18, 0),)})
    result = ValidateTableUseCase(catalog).execute(ValidateTableInput("ORDERS"))
    assert result.parquet_schema == {"ID": "int64"}
```

## 3. No Hollow Assertions (`is not None`, Missing `match=`, or Unreached Paths)

Always assert concrete domain values, state transitions, non-empty evidence, and specific error classes with `match=` on **every** `pytest.raises(...)` call (not only `DomainError`).

**Incorrect:**
```python
with pytest.raises(Exception):
    use_case.execute(ValidateTableInput(""))
```

**Correct:**
```python
with pytest.raises(InvalidTableNameError, match="table name must not be empty"):
    use_case.execute(ValidateTableInput(""))
```

- **Verify error reason & side effects:** When asserting `EXIT_ERROR` or failure states, also assert the expected error message/reason and expected state/file cleanup (never rely solely on exit codes or `assert x is not None`).
- **Verify path reachability:** Ensure negative tests actually reach the target failure point (e.g., an abort-during-write test must open the writer before triggering disk guard; a secret-redaction test must produce non-empty logs on a path that receives the secret).

## 4. Cover Boundary & Failure Cases and Keep Tests Focused

Every feature and adapter/infrastructure module must have corresponding tests covering `docs/SPEC.md` edge cases in small, single-purpose test functions (<= 40 lines, <= 5 `assert`s, one failure mode per test).

## 5. Enforce Boundary Value & Equivalence Partitioning Checklist

Before marking any feature or test PR complete, enumerate and test:

1. **Numeric / Precision Boundaries:** `min - 1`, `min`, `min + 1`, `max - 1`, `max`, `max + 1`, `0`, negative values, `bool` rejection on `int` fields, and `span == 0` (`min == max`).
2. **Type & Date Boundaries:** Supported upper/lower precision/scale (e.g., `NUMBER(18,0)` vs `NUMBER(19,0)`, `NUMBER(p,p)`, `TIMESTAMP(0)` vs `TIMESTAMP(6)`, `0001-01-01` / `9999-12-31`) and every unsupported/invalid variant in `docs/SPEC.md`.
3. **Range, Chunk & Empty Partitions:** One-sided bounds (`start` only / `end` only), inverted bounds (`start > end`), `max_chunks` exact limit vs `+ 1`, empty tables in both `full` and `chunked` modes, sparse middle empty chunks, and `include_null_chunk` `True` / `False`.
4. **Recovery & Resource Guards:** Mid-run (not only pre-flight or post-completion) interruption, partial evacuation, retry exhaustion, and disk-space guard rollback.

Reference: `tests/application/test_reference_example.py`
