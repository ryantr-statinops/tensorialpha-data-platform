---
name: commit-workflow
description: Atomic, conventional commits aligned with MarketStream waves.
---

# Commit Workflow Skill
1. Keep commits small and focused on one wave/concern (`feat`, `docs`, `build`, `test`, `chore`, `ci`).
2. Run `uv run ruff check .`, `uv run black --check .`, and `uv run pytest` before committing code changes.
3. Never commit `data/`, `*.parquet`, `.venv/`, or `.env`.
