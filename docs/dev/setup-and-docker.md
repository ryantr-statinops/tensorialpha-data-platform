# Setup & Docker Guide

## 1. Yêu cầu hệ thống
- **Python:** `>= 3.11`
- **Package Manager:** [`uv`](https://docs.astral.sh/uv/) (khuyên dùng) hoặc `pip`
- **Container Runtime:** Docker & Docker Compose v2 (`docker compose`)
- **Tài nguyên khuyến nghị:** RAM trống tối thiểu 3 GB cho toàn bộ stack.

---

## 2. Cài đặt môi trường phát triển cục bộ (`uv`)

```bash
# Cài đặt dependencies (bao gồm dev tools: pytest, ruff, black)
uv sync --extra dev

# Kích hoạt virtualenv
source .venv/bin/activate

# Chạy kiểm tra nhanh
uv run pytest
uv run ruff check .
uv run black --check .
```

Hoặc dùng `Makefile`:
```bash
make setup
make lint
make test
```

---

## 3. Cấu hình môi trường

Sao chép file cấu hình mẫu trước khi chạy:
```bash
cp configs/settings.example.yaml configs/settings.yaml
```

---

## 4. Khởi chạy toàn bộ stack bằng Docker Compose

```bash
# Build và chạy nền toàn bộ services (Redpanda, TimescaleDB, Prometheus, Grafana, Ingestion, Processor, Dashboard, Distribution)
docker compose up -d --build

# Xem logs
docker compose logs -f ingestion processor

# Kiểm tra tiêu thụ tài nguyên (mục tiêu < 3 GB RAM)
docker stats

# Dừng hệ thống
docker compose down
```

### Cổng dịch vụ mặc định
| Service | Port | Mục đích |
|---|---|---|
| Redpanda (Kafka API) | `9092` (internal) / `19092` (host) | Message broker |
| TimescaleDB (PostgreSQL) | `5432` | Silver & Gold storage |
| Prometheus | `9090` | Scrape `/metrics` |
| Grafana | `3000` | Observability dashboards |
| Streamlit | `8501` | Market & Order Book L2 UI |
| Distribution Gateway | `8080` | WS delta stream, Parquet Range API & `/health` |

## 5. Batch Jobs CLI

Sau khi `uv sync --extra dev`, lệnh `marketstream-jobs` hỗ trợ các job idempotent:

```bash
# Gộp Parquet Bronze theo giờ thành 1 file ngày (UTC)
uv run marketstream-jobs compact --date 2026-12-20 --bronze-dir data/bronze

# Quét gap nến 1m trong TimescaleDB và vá bằng Binance REST
uv run marketstream-jobs backfill \
  --symbol BTCUSDT \
  --start 2026-12-20T00:00:00+00:00 \
  --end 2026-12-20T02:00:00+00:00 \
  --dsn postgresql://marketstream:marketstream@localhost:5432/marketstream

# Backfill lịch sử MT5 (bars hoặc ticks) qua mt5linux RPC
uv run marketstream-jobs backfill-mt5 \
  --symbol XAUUSD \
  --stream bars \
  --timeframe M5 \
  --start 2026-12-20T00:00:00+00:00 \
  --end 2026-12-20T02:00:00+00:00 \
  --dsn postgresql://marketstream:marketstream@localhost:5432/marketstream
```

Có thể truyền `--config configs/settings.yaml` để lấy `bronze_dir`, `rest_url`, `symbol` và `dsn` từ file cấu hình thay vì truyền cờ CLI. Với `backfill-mt5`, CLI dùng `settings.mt5` (`rpc_host/rpc_port/broker_timezone/symbols`) làm mặc định.
