# AGENTS.md

Repository operating instructions for AI coding agents and developers. Keep this file concise (<100 lines); detailed patterns live in `agents/rules/`.

## 1. Architecture & Directory Map

- **Mode:** `GREENFIELD_CLEAN_ARCHITECTURE`
- **Dependency Rule:** Dependencies must point strictly inward (`infrastructure -> adapters -> application -> domain`). Inner layers must never import outer frameworks (`oracledb`, `pyarrow`, `sqlite3`) or outer layers.
- **Key Paths:**
  - `src/oracle2parquet/domain/`: Pure business entities, value objects, domain errors, and `Protocol` ports (zero external imports).
  - `src/oracle2parquet/application/<feature>/`: Use cases. Cross-feature imports must go through `__init__.py` only; importing `<other>/internal/*` is forbidden.
  - `src/oracle2parquet/adapters/`: Inbound handlers (`inbound/`, e.g., CLI) and outbound port implementations (`outbound/`).
  - `src/oracle2parquet/infrastructure/`: Low-level runtime, OS/clock wrappers, DB/Parquet/SQLite driver wiring.
  - `src/oracle2parquet/contracts/`: Shared cross-boundary schemas & manifest DTOs.
  - `verification/`: `feature-map.json`, `check_guardrails.py`, and single-command verification runner `verify_cli.py`.
- **Golden Reference:** Before creating a new feature or test, inspect `src/oracle2parquet/application/_reference_example/` and `tests/application/test_reference_example.py` and follow their exact structure.

## 2. Standard Development & Testing Workflow

1. **Freeze Specification First (`docs/SPEC.md`):** Before implementing any feature or fix, verify alignment with `docs/SPEC.md` (Scope, Acceptance Criteria, Exit Codes, Type Mapping, Security Rules).
2. **Implement Within Boundaries:** Keep feature changes colocated inside a single feature directory. Never bypass type checks or linters with suppression directives (`# type: ignore`, `# noqa`, `# pylint: disable`) outside `src/oracle2parquet/infrastructure/`.
3. **Write Behavior-Driven Tests (`agents/rules/testing-anti-patterns.md`):**
   - Test public contracts (`__init__.py` or inbound adapters), never `internal/*` implementation details.
   - Avoid mocking internal domain/application modules; inject in-memory or fake port adapters from `adapters/outbound/`.
   - Assert concrete outputs, state transitions, and specific error types/messages (use `pytest.raises(SpecificError, match=...)`).
   - Cover `docs/SPEC.md` boundary/edge cases (empty inputs, unsupported Oracle types, `NULL` chunks, disk/signal limits), keeping each test <= 40 lines and <= 5 `assert`s.
4. **Update Verification Map & Run Single Gate:** Register user-facing commands/flows in `verification/feature-map.json`, then run:
   ```bash
   uv run python verification/verify_cli.py
   ```

## 3. Continuous Hardening (Three-Strike Rule)

- If a code review or verification failure repeats the same mistake **2 or more times**, promote the rule into `pyproject.toml` (Ruff / `import-linter`), `verification/check_guardrails.py`, or a safe wrapper in `src/oracle2parquet/infrastructure/`.
- Never modify `pyproject.toml`, `agents/rules/`, `verification/`, or `.github/CODEOWNERS` to weaken checks without explicit human approval.
