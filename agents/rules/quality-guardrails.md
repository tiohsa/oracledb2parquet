---
title: Ban Lint Suppressions and Raw Restricted APIs
impact: HIGH
tags:
  - quality
  - security
  - guardrails
---

# Ban Lint Suppressions and Raw Restricted APIs

Lint and type suppression comments (`# type: ignore`, `# noqa`, `# pylint: disable`) hide real bugs and erode deterministic guardrails. They are forbidden in `src/` and `tests/` outside `src/oracle2parquet/infrastructure/`. Additionally, raw `time.sleep` and relative imports are banned in favor of injected ports and absolute imports.

**Incorrect (silences type checker or calls raw sleep in application code):**

```python
import time
result = raw_value  # type: ignore[assignment]
time.sleep(1.0)
```

**Correct (fix the type contract and inject a backoff/clock port from infrastructure/):**

```python
from oracle2parquet.domain.reference_example import ColumnSpec
```

Reference: `pyproject.toml` (`[tool.ruff.lint.flake8-tidy-imports]`) and `verification/check_guardrails.py`
