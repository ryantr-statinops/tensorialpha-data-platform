---
name: tdd
description: Write unit, integration, and chaos tests before or alongside implementation.
---

# TDD & Chaos Testing Skill
1. Place fast deterministic unit tests in `tests/unit/` (no network or Docker required).
2. Place integration/replay tests in `tests/integration/`.
3. Always test financial precision (`Decimal`), UTC timestamps, sequence gap detection, and idempotency.
4. Run `uv run pytest` after every code change.
