# Agent Rules Sections

Modular rules in `agents/rules/` are organized by prefix:

- `architecture-*`: Clean Architecture dependency direction, feature colocation, and public/internal module boundaries.
- `quality-*`: Type safety, anti-suppression, restricted APIs, and `docs/SPEC.md` operational invariants.
- `testing-*`: Behavior-driven `pytest` standards and AI test anti-pattern prevention.
