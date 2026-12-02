---
name: py-code
description: Python 3.11+ asyncio, Pydantic v2, structlog, and ruff/black conventions.
---

# Python Code Conventions
1. Use Python 3.11+ type hints (`list[...]`, `dict[...]`, `X | Y`).
2. Use `decimal.Decimal` for all prices and quantities — never `float`.
3. Use `asyncio` cleanly without blocking the event loop (use `aiokafka`, `aiohttp`, `websockets`).
4. Format with `uv run black .` and lint with `uv run ruff check .` (line length 100).
