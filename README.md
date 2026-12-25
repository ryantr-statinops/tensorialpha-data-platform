# tensorialpha-data-platform (MarketStream)

**`tensorialpha-data-platform`** (core engine: **MarketStream**) is the local-first, event-driven real-time market-data platform of the **[TensoriAlpha](https://github.com/ryantr-statinops/tensorialpha-docs)** ecosystem. The primary data source is **MetaTrader 5** (broker terminal running locally on Linux via Wine), streaming ticks and OHLC bars for configured symbols (default: `XAUUSD`, `EURUSD`) through **Redpanda**, validated with **Pydantic v2** contracts, and stored in a **Medallion** layout (**Bronze** Parquet → **TimescaleDB** Silver/Gold). A thin **BFF gateway** serves REST history and WebSocket deltas to the separate TensoriAlpha frontend.

> History: MarketStream started as a Binance Spot (`BTCUSDT`) MVP (Sprints 1–6, see `docs/plan/sprints/`). The MT5 pivot (Phases 1–9) replaced that pipeline; Binance ingestion, L2 order-book processing and the Streamlit dashboard were removed in Phase 9.

---

## Architecture

```mermaid
flowchart LR
    MT5["MetaTrader 5 Terminal\n(Wine, mt5-terminal)"] -->|mt5linux RPC :18812| CONN["MT5 Connector\n(tick/bar pollers)"]
    CONN -->|aiokafka| RP["Redpanda Broker\nmarket.{symbol}.ticks|bars"]
    RP --> PROC["Processor\n(Pydantic v2 + normalize)"]
    PROC -->|Append-Only| BRONZE[("Bronze\nLocal Parquet")]
    PROC -->|Idempotent Upsert| TSDB[("Silver/Gold\nTimescaleDB")]
    TSDB --> BFF["Distribution BFF\n/api/v1/* + WS /ws/stream"]
    BFF --> PROXY["frontend-proxy (nginx)\n127.0.0.1:3000"] --> FE["TensoriAlpha Frontend"]
    CONN -.->|/metrics| PROM["Prometheus"]
    PROC -.->|/metrics| PROM
    PROM --> GRAF["Grafana"]
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Ingestion** | Python 3.11+, `asyncio`, `mt5linux` RPC client, tick/bar pollers with cursors & dedupe |
| **MT5 Terminal** | Wine container (`lprett/mt5linux`) with noVNC login, persisted Wine prefix volume |
| **Message Broker** | Redpanda (Kafka API) + `aiokafka` (`market.{symbol}.ticks`, `market.{symbol}.bars`) |
| **Data Contracts** | Pydantic v2 (`Decimal` financial precision, UTC timestamps, OHLC/spread checks) |
| **Processing** | MT5 tick/bar normalizers (Silver/Gold representations) |
| **Medallion Storage** | **Bronze:** partitioned Snappy `.parquet` by source/broker/symbol/stream/time · **Silver/Gold:** TimescaleDB hypertables `tick_silver` / `candle_gold` |
| **Observability** | `structlog` JSON, Prometheus, Grafana (provisioned) |
| **Distribution & Jobs** | FastAPI BFF (`/api/v1/symbols|bars|ticks/latest|status`), WS delta (`/ws/stream`), Parquet Range API, `jobs/` (`compact`, `backfill-mt5`) |

---

## Quick Start

### 1. Local Development (`uv`)
```bash
uv sync --extra dev
uv run ruff check .
uv run black --check .
uv run pytest -v
```

### 2. Full Docker Compose Stack (MT5-first, local host)
```bash
cp .env.example .env   # điền MT5_LOGIN / MT5_PASSWORD / MT5_SERVER / VNC_PASSWORD
docker compose up -d --build
```

Lần đầu cần đăng nhập MT5 qua noVNC tại http://127.0.0.1:6081 (xem `docs/dev/mt5-local-runbook.md`). Các cổng dev khác chỉ ở trong Docker network; muốn inspect từ host thì dùng override loopback:

```bash
docker compose -f docker-compose.yml -f docker-compose.debug.yml --profile debug up -d
# Grafana: http://127.0.0.1:3001 · Prometheus: http://127.0.0.1:9090
# Distribution: http://127.0.0.1:8080/health
```

Bật frontend (repo riêng, mặc định `../tensorialpha-frontend`): `docker compose --profile frontend up -d --build`, rồi mở http://127.0.0.1:3000.

### 3. BFF Endpoints & Batch Jobs

```bash
curl http://127.0.0.1:8080/api/v1/status
curl http://127.0.0.1:8080/api/v1/symbols
curl "http://127.0.0.1:8080/api/v1/bars?symbol=XAUUSD&timeframe=M5&limit=100"
curl "http://127.0.0.1:8080/api/v1/ticks/latest?symbol=XAUUSD"
# WebSocket: ws://127.0.0.1:8080/ws/stream?streams=ticks,bars
```

```bash
uv run marketstream-jobs compact --date 2026-12-20 --bronze-dir data/bronze
uv run marketstream-jobs backfill-mt5 \
  --symbol XAUUSD --stream bars --timeframe M5 \
  --start 2026-12-20T00:00:00+00:00 --end 2026-12-21T00:00:00+00:00
```

Chi tiết API: [docs/specs/05-mt5-bff-api.md](docs/specs/05-mt5-bff-api.md). Vận hành local: [docs/dev/mt5-local-runbook.md](docs/dev/mt5-local-runbook.md).

---

## Documentation

- [Documentation Hub](docs/README.md)
- [MT5 BFF REST & WebSocket API](docs/specs/05-mt5-bff-api.md)
- [System Architecture](docs/specs/03-system-architecture.md) *(Binance MVP era — xem ghi chú trong docs/specs/README.md)*
- [Setup & Docker Guide](docs/dev/setup-and-docker.md)
- [Roadmap & ADRs](docs/plan/README.md)
