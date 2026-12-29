# AGENTS.md

## Project Overview
**`tensorialpha-data-platform`** (core Python package `marketstream`) is a local-first, event-driven real-time market-data platform within the **TensoriAlpha** ecosystem, with **MetaTrader 5 as the first data source** (local Linux host, Wine terminal container). It polls MT5 tick/bar streams for configured symbols (default `XAUUSD`, `EURUSD`) via the `mt5linux` RPC bridge, buffers events through **Redpanda** (topics `market.{symbol}.ticks` / `market.{symbol}.bars`), validates contracts with **Pydantic v2**, stores data in a **Medallion** layout (**Local Parquet** Bronze → **TimescaleDB** Silver/Gold: `tick_silver`, `candle_gold`), and serves a BFF REST/WebSocket gateway to the separate TensoriAlpha frontend. Observability via **Prometheus + Grafana**.

> Current status: **MT5 Pivot Complete (Phases 1–9)**. The original Binance Spot MVP (Sprints 1–6, `BTCUSDT`, L2 order book, Streamlit dashboard) was fully removed in Phase 9; historical sprint/specs docs remain for reference. Current specs: `docs/specs/05-mt5-bff-api.md`; local runbook: `docs/dev/mt5-local-runbook.md`.

## Tech Stack & Environment
- **Language & Runtime:** Python `>=3.11` (declared in `pyproject.toml`)
- **Package Manager:** `uv` (`uv sync --extra dev`)
- **Core Libraries:** `pydantic>=2.7`, `pydantic-settings`, `aiokafka`, `structlog`, `pyarrow`, `psycopg[binary]`, `prometheus-client`, `fastapi`, `uvicorn`, `pyyaml` (plus `mt5linux` in the connector image)
- **Infrastructure (Docker Compose):** Redpanda (single-node), TimescaleDB (PostgreSQL), Prometheus, Grafana, MT5 Wine terminal (`mt5-terminal`)
- **Dev Tooling:** `pytest`, `pytest-asyncio`, `ruff`, `black`
- **CI:** GitHub Actions runs `ruff`, `black --check`, `pytest`, and Docker Compose topology validation

## Build and Development Commands
- **Environment setup (`uv`):**
  ```bash
  uv sync --extra dev
  source .venv/bin/activate
  ```
- **Run Tests:** `uv run pytest`
- **Lint & Format:** `uv run ruff check .` and `uv run black --check .`
- **Start Docker Stack:** `docker compose up -d --build`

## Coding Style & Mandatory DE Rules
- **Layout:** `src`-layout under `src/marketstream/` (`contracts/`, `ingestion/`, `transport/`, `processing/`, `storage/`, `observability/`, `distribution/`, `jobs/`).
- **Financial Precision:** NEVER use `float` for prices, quantities, spreads, or volumes. Always use `decimal.Decimal` in Python and `NUMERIC(18, 8)` / `NUMERIC(24, 8)` in TimescaleDB.
- **Timestamps:** Always store/process timestamps in UTC (`datetime` timezone-aware or epoch ms).
- **Idempotency:** Silver/Gold writes must be idempotent (`ON CONFLICT DO NOTHING` / `DO UPDATE`). Bronze Parquet is strictly append-only.
- **Data Contracts:** Use Pydantic v2 (`ConfigDict`, `pattern=`, not v1 `regex=` or `class Config:`).
- **Topics:** Use the canonical MT5 topics: `market.{symbol}.ticks`, `market.{symbol}.bars`.
- **Logging:** Use `structlog` JSON logging with context (`service`, `symbol`, `event`, `latency_ms`).
- **Artifacts:** Never commit `data/`, `*.parquet`, `.env`, or local secrets.

## Learning & Execution Workflow
Follow the 4-step workflow in `.agents/workflows/sprint-execution.md` for every feature (originally written for Sprints 1–5; applies unchanged to phase/feature work on the MT5 pipeline):
1. Concept & Trade-offs → 2. Blueprint & Contract → 3. Implementation & Unit Tests → 4. Chaos Testing.
- Current architecture: `docs/specs/06-mt5-system-architecture.md`; data model: `docs/specs/07-mt5-data-model.md`; pivot decision: `docs/plan/adr/0007-mt5-first-data-source.md`.
