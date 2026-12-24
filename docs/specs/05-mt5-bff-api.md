# 05 · MT5 BFF REST & WebSocket API

Distribution Gateway cung cấp lớp BFF (Backend-for-Frontend) cho dữ liệu MT5 đã được chuẩn hóa trong **TimescaleDB** và **Bronze Parquet**. Frontend chỉ cần kết nối tới gateway này; không truy cập trực tiếp Redpanda hay TimescaleDB.

## Base URL

- Local Docker Compose: `http://127.0.0.1:8080` (Phase 8 sẽ bind cổng gateway vào localhost; frontend proxy qua `/api`).
- OpenAPI docs: `GET /docs`, `GET /openapi.json`.
- Health check: `GET /health` → `{"status": "ok"}`.

## REST Endpoints

### `GET /api/v1/symbols`

Trả về danh sách symbol và timeframe được cấu hình từ `settings.mt5`.

```json
{
  "symbols": [
    {
      "symbol": "XAUUSD",
      "broker": "mt5",
      "timeframes": ["M1", "M5", "M15", "H1"]
    },
    {
      "symbol": "EURUSD",
      "broker": "mt5",
      "timeframes": ["M1", "M5", "M15", "H1"]
    }
  ]
}
```

### `GET /api/v1/bars`

Lịch sử nến MT5 từ bảng Gold `candle_gold`, sắp xếp theo `open_time_utc` tăng dần.

| Query param | Bắt buộc | Mô tả |
|---|---|---|
| `symbol` | Có | Symbol đã cấu hình (không phân biệt hoa/thường). Symbol lạ trả `404`. |
| `timeframe` | Có | Một giá trị trong `Timeframe` (`M1`, `M5`, `M15`, `H1`, `D1`, …). Giá trị lạ trả `422`. |
| `limit` | Không | Số nến tối đa, mặc định `500`, khoảng `1..5000`. Lấy `limit` nến mới nhất trong khoảng thời gian. |
| `start` | Không | Thời điểm UTC bắt đầu (ISO-8601, timezone-aware), lọc `open_time_utc >= start`. |
| `end` | Không | Thời điểm UTC kết thúc (ISO-8601, timezone-aware), lọc `open_time_utc < end`. |

Lỗi validation:

- `400` nếu timestamp thiếu timezone hoặc `start >= end`.
- `404` nếu symbol không có trong cấu hình.
- `422` nếu thiếu/sai `symbol`, `timeframe` hoặc `limit` ngoài khoảng.
- `503` nếu không truy vấn được TimescaleDB.

Response:

```json
{
  "broker": "mt5",
  "symbol": "XAUUSD",
  "timeframe": "M5",
  "bars": [
    {
      "broker": "mt5",
      "symbol": "XAUUSD",
      "timeframe": "M5",
      "open_time_ms": 1700000000000,
      "open_time_utc": "2023-11-14T22:13:20Z",
      "close_time_ms": 1700000300000,
      "close_time_utc": "2023-11-14T22:18:20Z",
      "open_price": "2000.00",
      "high_price": "2001.00",
      "low_price": "1999.50",
      "close_price": "2000.50",
      "tick_volume": 120,
      "real_volume": "4.0",
      "spread": "20",
      "is_closed": true,
      "ingested_at_utc": "2026-12-24T10:00:01Z"
    }
  ]
}
```

Mọi giá trị giá/khối lượng được serialize dạng **chuỗi thập phân** để giữ độ chính xác tài chính; frontend không nên parse thành float cho tính toán.

### `GET /api/v1/ticks/latest`

Trả về tick mới nhất từ bảng Silver `tick_silver` cho symbol được cấu hình.

| Query param | Bắt buộc | Mô tả |
|---|---|---|
| `symbol` | Có | Symbol đã cấu hình. |

- `404` nếu symbol lạ hoặc chưa có tick nào trong DB.
- `503` nếu không truy vấn được TimescaleDB.

```json
{
  "broker": "mt5",
  "symbol": "XAUUSD",
  "tick": {
    "broker": "mt5",
    "symbol": "XAUUSD",
    "time_msc": 1700000000000,
    "time_utc": "2023-11-14T22:13:20Z",
    "bid": "2000.10",
    "ask": "2000.30",
    "spread": "0.20",
    "mid": "2000.20",
    "last": "2000.20",
    "volume": "1.5",
    "flags": 6,
    "ingested_at_utc": "2026-12-24T10:00:01Z"
  }
}
```

### `GET /api/v1/status`

Trạng thái gateway và kết nối TimescaleDB. Endpoint luôn trả `200`; `status` là `degraded` và `database` là `unavailable` nếu ping DB thất bại.

```json
{
  "status": "ok",
  "service": "marketstream-distribution",
  "broker": "mt5",
  "symbols": ["XAUUSD", "EURUSD"],
  "timeframes": ["M1", "M5", "M15", "H1"],
  "database": "ok",
  "server_time_utc": "2026-12-24T10:00:00Z"
}
```

## WebSocket Streaming

### `WS /ws/stream`

Gateway nhận envelope MT5 từ Redpanda (`market.{symbol}.ticks`, `market.{symbol}.bars`) và broadcast delta tới client đã subscribe theo tên stream.

- Query `streams`: danh sách stream cách nhau bởi dấu phẩy, ví dụ `/ws/stream?streams=ticks,bars`; dùng `all` để nhận mọi stream.
- Client có thể gửi bất kỳ text nào (ví dụ `ping`) để giữ kết nối; server không yêu cầu payload đặc biệt.

Message delta:

```json
{
  "stream": "ticks",
  "symbol": "XAUUSD",
  "event_id": "0f7d0e8c-...",
  "payload": {
    "broker": "mt5",
    "symbol": "XAUUSD",
    "time_msc": 1700000000000,
    "bid": "2000.10",
    "ask": "2000.30",
    "received_at_utc": "2026-12-24T10:00:00Z"
  }
}
```

`stream` nhận giá trị `ticks` hoặc `bars` (các stream legacy `trades`, `klines`, `depth-diffs` vẫn được map trong giai đoạn chuyển tiếp).

## Bronze Parquet Serving

Các endpoint cũ vẫn được giữ nguyên cho client tải Parquet:

- `GET /parquet/files` — liệt kê file Bronze Parquet.
- `GET /parquet/files/{path}` — tải file hoặc HTTP Range request (`206 Partial Content`); chặn path traversal và chỉ phục vụ file `.parquet`.
