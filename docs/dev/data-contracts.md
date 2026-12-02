# Data Contracts & Broker Conventions

## 1. Redpanda Topics (Kafka-compatible)

Tất cả topics cho cặp `BTCUSDT` MVP sử dụng **1 partition** để đảm bảo thứ tự sự kiện tuyệt đối:

| Topic | Stream nguồn | Producer | Consumer |
|---|---|---|---|
| `market.btcusdt.trades` | `btcusdt@trade` | `ingestion` | `processor` |
| `market.btcusdt.klines` | `btcusdt@kline_1m` | `ingestion` | `processor` |
| `market.btcusdt.depth-diffs` | `btcusdt@depth@100ms` | `ingestion` | `processor` |

- Thư viện client: **`aiokafka`** (`AIOKafkaProducer`, `AIOKafkaConsumer`).
- Message key: `b"BTCUSDT"`.

---

## 2. Quy tắc Pydantic v2 & Độ chính xác tài chính

- **Tuyệt đối không dùng `float`** cho giá (`price`), khối lượng (`quantity`), `spread`, `mid_price`. Luôn parse thẳng từ string JSON sang `decimal.Decimal`.
- Sử dụng cú pháp **Pydantic v2**:
  - `model_config = ConfigDict(populate_by_name=True)`
  - `Field(alias=..., pattern=...)` (không dùng `regex=` của v1).
- Mọi timestamp lưu trong database phải quy đổi về **UTC** (`datetime` timezone-aware hoặc `*_ms` epoch milliseconds kèm cột `*_utc`).

---

## 3. Quy tắc Idempotency tại TimescaleDB

- **`trade_silver`:** `INSERT INTO ... ON CONFLICT (symbol, trade_id, trade_time_utc) DO NOTHING`
- **`ohlcv_candle_gold`:** `INSERT INTO ... ON CONFLICT (symbol, interval, open_time_utc) DO UPDATE SET ...` (chỉ cập nhật khi nến cũ chưa `is_closed = TRUE` hoặc payload mới hơn).
- **`order_book_snapshot_gold`:** Chỉ ghi khi trạng thái `L2Engine` là `SYNCHRONIZED`.
