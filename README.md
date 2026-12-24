# tensorialpha-data-platform (MarketStream)

**`tensorialpha-data-platform`** (core engine: **MarketStream**) is the real-time Market Data Engineering & Distribution platform of the **[TensoriAlpha](https://github.com/ryantr-statinops/tensorialpha-docs)** ecosystem for **`BTCUSDT` (Binance Spot)**. It demonstrates end-to-end streaming ingestion, durable Kafka-compatible buffering, Pydantic v2 data contracts, stateful L2 Order Book reconstruction, Medallion storage, and production-style observability.

---

## Architecture

```mermaid
flowchart LR
    WS["Binance Spot WS & REST\n(BTCUSDT)"] --> ING["Ingestion Service\n(asyncio + Backoff/Jitter)"]
    ING -->|aiokafka| RP["Redpanda Broker\n(3 Canonical Topics)"]
    RP --> PROC["Processing Engine\n(Pydantic v2 + L2 Order Book)"]
    PROC -->|Append-Only| BRONZE[("Bronze\nLocal Parquet")]
    PROC -->|Idempotent Upsert| TSDB[("Silver & Gold\nTimescaleDB")]
    ING -.->|/metrics| PROM["Prometheus"]
    PROC -.->|/metrics| PROM
    PROM --> GRAF["Grafana"]
    TSDB --> UI["Streamlit UI"]
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Ingestion** | Python 3.11+, `asyncio`, `websockets`, `aiohttp` |
| **Message Broker** | Redpanda (Kafka API) + `aiokafka` (`market.btcusdt.{trades,klines,depth-diffs}`) |
| **Data Contracts** | Pydantic v2 (`Decimal` financial precision, clock-drift & range checks) |
| **Stateful Processing** | In-memory L2 Order Book (Top 1000 Bids/Asks, sequence gap auto-resync) |
| **Medallion Storage** | **Bronze:** Hourly partitioned Snappy `.parquet` · **Silver/Gold:** TimescaleDB Hypertables |
| **Observability & UI** | `structlog` JSON, Prometheus, Grafana (provisioned), Streamlit |
| **Thin Distribution & Jobs** | FastAPI WS Delta (`/ws/stream`), Parquet Range API (`/parquet/files`), `jobs/` (`compact`, `backfill`) |

---

## Quick Start

### 1. Local Development (`uv`)
```bash
uv sync --extra dev
uv run ruff check .
uv run black --check .
uv run pytest -v
```

### 2. Full Docker Compose Stack
```bash
docker compose up -d --build
```

- **Grafana:** `http://localhost:3000` (`admin` / `admin`)
- **Prometheus:** `http://localhost:9090`
- **Streamlit UI:** `http://localhost:8501`
- **Distribution Gateway:** `http://localhost:8080/health` · `ws://localhost:8080/ws/stream` · `http://localhost:8080/parquet/files`

### 3. Distribution Gateway & Batch Jobs (local)
Run the Thin-Server Gateway outside Docker (requires Redpanda and Bronze data):
```bash
MARKETSTREAM_DISTRIBUTION_HOST=0.0.0.0 \
MARKETSTREAM_DISTRIBUTION_PORT=8080 \
uv run python -m marketstream.distribution.main
```

Query endpoints:
```bash
curl http://localhost:8080/health
curl http://localhost:8080/parquet/files
curl -H "Range: bytes=0-3" http://localhost:8080/parquet/files/<relative-path>
```

Run idempotent jobs via the bundled CLI:
```bash
uv run marketstream-jobs compact --date 2026-12-20 --bronze-dir data/bronze
uv run marketstream-jobs backfill \
  --symbol BTCUSDT \
  --start 2026-12-20T00:00:00+00:00 \
  --end 2026-12-20T02:00:00+00:00

# MT5 history backfill (bars or ticks) via mt5linux RPC
uv run marketstream-jobs backfill-mt5 \
  --symbol XAUUSD \
  --stream bars \
  --timeframe M5 \
  --start 2026-12-20T00:00:00+00:00 \
  --end 2026-12-20T02:00:00+00:00
```

---

## Documentation

- [Documentation Hub](docs/README.md)
- [System Architecture](docs/specs/03-system-architecture.md)
- [Data Model & Contracts](docs/specs/04-data-model-and-contracts.md)
- [Chaos & Debugging Runbook](docs/dev/chaos-and-debugging.md)
- [Roadmap & ADRs](docs/plan/README.md)
