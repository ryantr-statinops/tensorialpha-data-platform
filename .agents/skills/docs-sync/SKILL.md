---
name: docs-sync
description: Keep docs/specs, docs/dev, and docs/plan aligned with codebase changes.
---

# Docs Sync Skill
1. Whenever topics, schemas, or services change in `src/marketstream/`, update:
   - `docs/specs/03-system-architecture.md` or `04-data-model-and-contracts.md`
   - `docs/dev/data-contracts.md`
2. Whenever an architectural decision changes, add or update an ADR in `docs/plan/adr/`.
3. Update `AGENTS.md` if build/test commands or project layout change.
