---
title: Enforce Clean Architecture Dependency Direction
impact: CRITICAL
tags:
  - architecture
  - boundaries
  - clean-architecture
---

# Enforce Clean Architecture Dependency Direction

Dependencies must point strictly inward (`infrastructure -> adapters -> application -> domain`). Keeping `domain/` free of `oracledb`, `pyarrow`, `sqlite3`, and outer layers makes core chunk planning, type mapping, and state invariants deterministically testable without an Oracle database. `import-linter` enforces these contracts on every verification run.

**Incorrect (violates inward dependency rule):**

```python
# src/oracle2parquet/domain/schema_checker.py
import oracledb  # Forbidden: domain must not depend on database drivers
```

**Correct (uses a domain Protocol port implemented in adapters/outbound/):**

```python
# src/oracle2parquet/domain/reference_example.py
from typing import Protocol

class SchemaCatalogPort(Protocol):
    def list_columns(self, table_name: str) -> tuple[ColumnSpec, ...]: ...
```

Reference: `src/oracle2parquet/application/_reference_example/`
