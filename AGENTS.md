# AGENTS.md

## Project Overview
**`tensorialpha-data-platform`** (core Python package `marketstream`) is a local-first, event-driven real-time Crypto Market Data Engineering Platform for `BTCUSDT` (Binance Spot) within the **TensoriAlpha** ecosystem. It ingests WebSocket streams (`trade`, `kline_1m`, `depth@100ms`) and REST snapshots, buffers events through **Redpanda** (Kafka-compatible), validates contracts with **Pydantic v2**, reconstructs an **L2 Order Book** state machine, stores data in a **Medallion** layout (**Local Parquet** Bronze → **TimescaleDB** Silver/Gold), and monitors health via **Prometheus + Grafana + Streamlit**.

> Current status: **MVP Implemented (Sprints 1–5)**. Documentation, `.agents/`, packaging, configs, Docker Compose, ingestion, Redpanda transport, Pydantic v2 contracts, L2 Order Book engine, Medallion storage, Grafana/Prometheus, Streamlit UI, and unit/integration tests are in place. Sprint 6 (Post-MVP Distribution API/SDK) is planned in `docs/plan/roadmap.md`.

## Tech Stack & Environment
- **Language & Runtime:** Python `>=3.11` (declared in `pyproject.toml`)
- **Package Manager:** `uv` (`uv sync --extra dev`)
- **Core Libraries:** `pydantic>=2.7`, `pydantic-settings`, `aiokafka`, `websockets`, `aiohttp`, `structlog`, `pyarrow`, `psycopg[binary]`, `prometheus-client`, `streamlit`, `pyyaml`
- **Infrastructure (Docker Compose):** Redpanda (single-node), TimescaleDB (PostgreSQL), Prometheus, Grafana
- **Dev Tooling:** `pytest`, `pytest-asyncio`, `ruff`, `black`
- **CI:** GitHub Actions runs `ruff`, `black --check`, and `pytest`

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
- **Layout:** `src`-layout under `src/marketstream/` (`contracts/`, `ingestion/`, `transport/`, `processing/`, `storage/`, `observability/`, `dashboard/`, `distribution/`, `jobs/`).
- **Financial Precision:** NEVER use `float` for prices, quantities, spreads, or volumes. Always use `decimal.Decimal` in Python and `NUMERIC(18, 8)` / `NUMERIC(24, 8)` in TimescaleDB.
- **Timestamps:** Always store/process timestamps in UTC (`datetime` timezone-aware or epoch ms).
- **Idempotency:** Silver/Gold writes must be idempotent (`ON CONFLICT DO NOTHING` / `DO UPDATE`). Bronze Parquet is strictly append-only.
- **Data Contracts:** Use Pydantic v2 (`ConfigDict`, `pattern=`, not v1 `regex=` or `class Config:`).
- **Topics:** Use the 3 canonical topics: `market.btcusdt.trades`, `market.btcusdt.klines`, `market.btcusdt.depth-diffs`.
- **Logging:** Use `structlog` JSON logging with context (`service`, `symbol`, `event`, `latency_ms`).
- **Artifacts:** Never commit `data/`, `*.parquet`, `.env`, or local secrets.

## Learning & Execution Workflow
Follow the 4-step workflow in `.agents/workflows/sprint-execution.md` for every Sprint feature:
1. Concept & Trade-offs → 2. Blueprint & Contract → 3. Implementation & Unit Tests → 4. Chaos Testing.
