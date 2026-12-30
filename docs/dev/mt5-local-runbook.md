# MT5 Local Runbook

Vận hành stack MT5-first trên máy Linux local: terminal Wine (`mt5-terminal`), connector poll tick/bar, processor ghi Bronze/TimescaleDB và BFF gateway cho frontend. Tài liệu này đi cùng `docs/dev/setup-and-docker.md`.

## 1. Kiến trúc rút gọn

```
Broker MT5
  └─> mt5-terminal (Wine + mt5linux RPC :18812, nội bộ Docker)
        └─> mt5-connector ──Redpanda market.{symbol}.ticks|bars──> processor-mt5
                                                              ├─> Bronze Parquet (append-only)
                                                              └─> TimescaleDB tick_silver / candle_gold
        └─> distribution (BFF REST /api/v1/* + WS /ws/stream)
              └─> frontend-proxy (nginx, 127.0.0.1:3000) ──> trình duyệt
```

RPC `18812` và Redpanda/TimescaleDB **không** publish ra host trong `docker-compose.yml` mặc định. Muốn inspect từ host, dùng override debug (loopback-only):

```bash
docker compose -f docker-compose.yml -f docker-compose.debug.yml --profile debug up -d
```

## 2. Khởi động lần đầu

```bash
cp .env.example .env        # điền MT5_LOGIN, MT5_PASSWORD, MT5_SERVER, VNC_PASSWORD
docker compose up -d --build
docker compose ps           # mt5-terminal phải chuyển sang healthy (RPC :18812)
docker compose logs -f mt5-terminal mt5-connector
```

Đăng nhập MT5 qua noVNC tại http://127.0.0.1:6081 (`VNC_PASSWORD`), chọn **File → Login to Trade Account** và lưu thông tin đăng nhập. Wine prefix nằm trong volume `mt5_wine_prefix` nên lần đăng nhập được giữ qua các lần restart container.

Nếu `mt5-connector` thoát vòng lặp restart (`restart: unless-stopped`) trước khi đăng nhập xong, đó là hành vi mong đợi: connector chỉ kết nối được khi terminal đã login. Sau khi login, connector tự chạy lại và bắt đầu poll.

## 3. Kiểm tra nhanh end-to-end

```bash
# Gateway (qua debug override ở mục 1, hoặc từ frontend proxy)
curl http://127.0.0.1:8080/health
curl http://127.0.0.1:8080/api/v1/status
curl "http://127.0.0.1:8080/api/v1/bars?symbol=XAUUSD&timeframe=M5&limit=5"
curl "http://127.0.0.1:8080/api/v1/ticks/latest?symbol=XAUUSD"

# Metrics của các service MT5 (trong Docker network)
docker compose exec mt5-connector python -c \
  "import urllib.request; print(urllib.request.urlopen('http://localhost:8002/metrics').status)"
docker compose exec processor-mt5 python -c \
  "import urllib.request; print(urllib.request.urlopen('http://localhost:8001/metrics').status)"
```

Chạy test không cần Wine/Redpanda/Timescale thật:

```bash
uv run pytest tests/integration/test_mt5_replay_e2e.py -q
```

## 4. Backfill & compaction

```bash
# Lấp khoảng trống lịch sử MT5 (bars hoặc ticks) từ terminal đang login
uv run tensorialpha-jobs backfill-mt5 \
  --symbol XAUUSD --stream bars --timeframe M5 \
  --start 2026-12-20T00:00:00+00:00 --end 2026-12-21T00:00:00+00:00

# Gộp Bronze Parquet MT5 theo ngày UTC (gom theo source/broker/symbol/stream)
uv run tensorialpha-jobs compact --date 2026-12-20 --bronze-dir data/bronze
```

## 5. Khắc phục sự cố thường gặp

| Triệu chứng | Nguyên nhân khả dĩ | Cách xử lý |
|---|---|---|
| `mt5-terminal` không bao giờ `healthy` | RPC server chưa lên; xem log khởi tạo Wine | `docker compose logs mt5-terminal`; build lại image: `docker compose build mt5-terminal` |
| Connector restart liên tục, log `initialize failed` | Terminal chưa đăng nhập hoặc sai server | Đăng nhập lại qua noVNC; kiểm tra `MT5_SERVER` trong `.env` đúng tên server của broker |
| Tick/bar không có dữ liệu mới | Sai symbol/timeframe trong `settings.mt5`, hoặc broker đóng cửa thị trường | Kiểm tra `configs/settings.yaml`; thử `backfill-mt5` để xác nhận terminal đọc được dữ liệu |
| `/api/v1/status` trả `degraded` | TimescaleDB chưa sẵn sàng hoặc sai DSN | `docker compose ps timescaledb`; kiểm tra `TENSORIALPHA_STORAGE__TIMESCALEDB_DSN` |
| Frontend gọi API lỗi 404/502 | Proxy chưa trỏ đúng upstream, hoặc frontend dùng hostname nội bộ trong code trình duyệt | Frontend chỉ dùng path tương đối `/api/v1` và `/ws/stream`; kiểm tra `deployments/nginx/frontend.conf` |
| Muốn reset trạng thái đăng nhập Wine | Prefix hỏng hoặc đổi tài khoản broker | `docker compose down` rồi xóa volume: `docker volume rm tensorialpha-platform_mt5_wine_prefix` (mất lịch sử đăng nhập, không ảnh hưởng Bronze/TimescaleDB) |
