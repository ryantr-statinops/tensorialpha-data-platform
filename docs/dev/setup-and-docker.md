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
# Build và chạy nền toàn bộ services (MT5 Terminal, MT5 Connector, Processor MT5, Redpanda, TimescaleDB, Prometheus, Grafana, Ingestion, Processor, Dashboard, Distribution)
docker compose up -d --build

# Xem logs
docker compose logs -f mt5-terminal mt5-connector processor-mt5

# Kiểm tra tiêu thụ tài nguyên (mục tiêu < 3 GB RAM)
docker stats

# Dừng hệ thống
docker compose down
```

### Cổng dịch vụ mặc định

Trong `docker-compose.yml` mặc định, các service chỉ nói chuyện qua Docker network nội bộ (`expose`, không publish ra host). Cổng host duy nhất gồm noVNC của `mt5-terminal` trên loopback và frontend proxy khi bật profile `frontend`.

| Service | Port | Mục đích |
|---|---|---|
| MT5 RPC (`mt5-terminal`) | `18812` (internal) | Cầu nối `mt5linux` giữa connector và terminal Wine |
| noVNC (`mt5-terminal`) | `127.0.0.1:6081` → `8080` | Đăng nhập MT5 lần đầu (`MT5_NOVNC_PORT` trong `.env`) |
| Redpanda | `9092` (internal) / `19092` (debug) | Message broker |
| TimescaleDB | `5432` (internal; debug: loopback) | Silver & Gold storage |
| Prometheus | `9090` (internal; debug: loopback) | Scrape `/metrics` |
| Grafana | `3000` (internal; debug: `127.0.0.1:3001`) | Observability dashboards |
| Streamlit | `8501` (internal; debug: loopback) | Market & Order Book L2 UI |
| Distribution Gateway | `8080` (internal; debug: loopback) | BFF REST `/api/v1/*`, WS delta stream & `/health` |
| Frontend proxy (profile `frontend`) | `127.0.0.1:3000` | Cổng duy nhất trình duyệt dùng: page + proxy `/api`, `/ws` sang gateway |

Để inspect từ host, dùng override loopback-only (xem mục 4a và runbook MT5):

```bash
docker compose -f docker-compose.yml -f docker-compose.debug.yml --profile debug up -d
# Grafana: http://127.0.0.1:3001 · Prometheus: http://127.0.0.1:9090
# Distribution: http://127.0.0.1:8080/health · Streamlit: http://127.0.0.1:8501
```

Bật frontend (repo riêng, mặc định ở thư mục anh em `../tensorialpha-frontend`, đổi bằng `FRONTEND_BUILD_CONTEXT` trong `.env`):

```bash
docker compose --profile frontend up -d --build
# Mở http://127.0.0.1:3000 — frontend gọi /api/v1 và /ws/stream same-origin
```

## 4a. MT5 terminal (Wine) — đăng nhập lần đầu qua noVNC

Stack MT5-first chạy một container `mt5-terminal` (Wine + MetaTrader 5 + cầu nối RPC `mt5linux`, upstream image `lprett/mt5linux`). RPC port `18812` chỉ nằm trong Docker network nội bộ; cổng duy nhất publish ra host là giao diện noVNC trên loopback để đăng nhập thủ công.

```bash
cp .env.example .env   # điền MT5_LOGIN / MT5_PASSWORD / MT5_SERVER / VNC_PASSWORD
docker compose up -d --build mt5-terminal mt5-connector
docker compose logs -f mt5-terminal
```

1. Mở **http://127.0.0.1:6081** (đổi được bằng `MT5_NOVNC_PORT` trong `.env`), nhập `VNC_PASSWORD`.
2. Trong MetaTrader 5, chọn **File → Login to Trade Account**, nhập số tài khoản, mật khẩu và server của broker. Bật tùy chọn lưu thông tin đăng nhập để terminal tự đăng nhập lại sau khi restart nhờ volume `mt5_wine_prefix`.
3. Kiểm tra RPC đã sẵn sàng: `docker compose ps` cho thấy `mt5-terminal` ở trạng thái `healthy`, sau đó `mt5-connector` mới bắt đầu poll tick/bar.
4. Nếu để trống `MT5_LOGIN`/`MT5_PASSWORD`/`MT5_SERVER` trong `.env`, terminal khởi động không autologin và entrypoint sẽ cảnh báo trong log; khi đó bắt buộc đăng nhập tay qua noVNC trước khi connector kết nối được.

> Không commit `.env`. Mật khẩu VNC chỉ bảo vệ giao diện đăng nhập trên loopback, không thay thế bảo mật mạng: không đổi binding sang `0.0.0.0`.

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
