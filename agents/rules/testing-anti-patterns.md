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

## 3. No Hollow Assertions (`is not None` / Bare `pytest.raises(Exception)`)

Always assert concrete domain values, state transitions, and specific error classes with `match=`.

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

## 4. Cover Boundary & Failure Cases and Keep Tests Focused

Every feature test suite must include edge cases defined in `docs/SPEC.md` (empty inputs, unsupported Oracle types, `NULL` chunks, boundary dates) in small, single-purpose test functions (<= 40 lines, <= 5 `assert`s).

Reference: `tests/application/test_reference_example.py`
