# Data Contracts & Broker Conventions (MT5-first)

## 1. Redpanda Topics (Kafka-compatible)

Mỗi symbol có 2 topic canonical, mỗi topic dùng **1 partition** để đảm bảo thứ tự sự kiện tuyệt đối theo symbol:

| Topic | Stream nguồn | Producer | Consumer |
|---|---|---|---|
| `market.{symbol}.ticks` | MT5 tick (bid/ask) | `mt5-connector` | `processor` |
| `market.{symbol}.bars` | MT5 OHLC bar đã đóng | `mt5-connector` | `processor` |

- Thư viện client: **`aiokafka`** (`AIOKafkaProducer`, `AIOKafkaConsumer`); connector dùng `RedpandaProducer.send_message(topic, value, key)`.
- Message key: tên symbol (`"XAUUSD"`), đảm bảo tất cả event của một symbol vào cùng partition.
- Topic template cấu hình được qua `mt5.tick_topic_template` / `mt5.bar_topic_template` (mặc định `market.{symbol}.ticks|bars`, symbol viết thường).

## 2. Envelope chuẩn

Mọi event publish qua Redpanda đều là envelope JSON thống nhất (xem `ingestion/mt5_publisher.py`):

```json
{
  "event_id": "uuid4",
  "source": "mt5",
  "broker": "mt5",
  "symbol": "XAUUSD",
  "stream_type": "tick",
  "ingested_at_utc": "2026-12-24T10:00:00+00:00",
  "connection_id": "mt5-connector",
  "payload": { "...": "TickContract/BarContract fields" }
}
```

- `stream_type` là `tick` hoặc `bar` (canonical, dùng cho routing và partition Bronze).
- `payload` là JSON-safe: `Decimal` → chuỗi, `datetime` → ISO-8601 UTC, `Enum` → giá trị.
- Processor validate lại bằng `validate_mt5_event()`; envelope sai contract bị drop và đếm vào `events_dropped_total`.

## 3. Quy tắc Pydantic v2 & Độ chính xác tài chính

- **Tuyệt đối không dùng `float`** cho giá (`bid`, `ask`, `open_price`, …), khối lượng, `spread`, `mid`. Luôn parse thẳng từ chuỗi/giá trị MT5 sang `decimal.Decimal` (`ingestion/mt5_mapper.decimal_from`).
- Sử dụng cú pháp **Pydantic v2**: `model_config = ConfigDict(...)`, `Field(...)` với validator mô hình (`_check_spread`, `_check_ohlc`), không dùng cú pháp v1.
- Timestamp xử lý theo hai lớp:
  - **Broker wall-clock → UTC**: MT5 trả `time_msc`/`time` theo đồng hồ broker; `mt5_mapper` re-tag với `broker_timezone` rồi quy đổi UTC trước khi tạo contract.
  - Mọi timestamp lưu DB là **UTC** (`datetime` timezone-aware hoặc `*_ms` epoch milliseconds kèm cột `*_utc`).

## 4. Quy tắc Idempotency tại TimescaleDB

- **`tick_silver`:** `INSERT ... ON CONFLICT (broker, symbol, time_msc) DO NOTHING` — tick trùng lặp bị bỏ qua hoàn toàn.
- **`candle_gold`:** `INSERT ... ON CONFLICT (broker, symbol, timeframe, open_time_utc) DO UPDATE SET ...` — bar đóng lại được cập nhật tại chỗ (ví dụ điều chỉnh cuối phiên của broker).
- Bronze Parquet là **append-only**: mỗi envelope tạo một row mới theo partition `source/broker/symbol/stream/year/month/day/hour`; dedupe chỉ xảy ra ở Silver/Gold và khi compact theo `event_id`.
