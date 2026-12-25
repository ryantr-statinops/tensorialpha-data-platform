# 07 · Mô hình dữ liệu & Hợp đồng dữ liệu MT5

> **Trạng thái:** Đặc tả hiện hành · Phiên bản pivot MT5 (Phase 1–9) · Thay thế [04-data-model-and-contracts.md](04-data-model-and-contracts.md) (hồ sơ lịch sử era Binance)

## Mục lục

1. [Kiến trúc Medallion](#1-kiến-trúc-medallion)
2. [Data contracts](#2-data-contracts) *(B2)*
3. [Envelope chuẩn & ERD](#3-envelope-chuẩn--erd) *(B3)*
4. [Idempotency semantics](#4-idempotency-semantics) *(B4)*
5. [Quy ước UTC hai lớp](#5-quy-ước-utc-hai-lớp) *(B4)*

---

## 1. Kiến trúc Medallion

Medallion ở đây phục vụ 3 hứa hẹn: **Replay** (phát lại từ raw), **Audit** (truy vết nguồn gốc từng event), **Idempotent** (chống trùng lặp).

```mermaid
flowchart LR
    A["Envelope JSON\n(mt5-connector publish)"] -->|"append-only\nghi raw trước"| B[("BRONZE · Local Parquet\nsource/broker/symbol/stream/\nyear/month/day/hour\n(Payload nguyên bản + metadata)")]
    B -->|"validate_mt5_event\nnormalize_mt5_tick"| C[("SILVER · TimescaleDB\ntick_silver\n(UTC, DECIMAL, spread/mid)")]
    B -->|"validate_mt5_event\nnormalize_mt5_bar"| D[("GOLD · TimescaleDB\ncandle_gold\n(OHLC + tick/real volume)")]

    B -.->|"jobs compact\n(dedupe event_id)"| B2[("compacted/\nbronze_YYYYMMDD.parquet\n(gom file theo nhóm)")]
    B -.->|"replay khi cần"| C
    B -.->|"replay khi cần"| D
```

**Phân vai với tài liệu dev:** đặc tả này là **nguồn chân lý đầy đủ** (schema, khóa, ngữ nghĩa). [`dev/data-contracts.md`](../dev/data-contracts.md) là *cheat-sheet* vận hành ngắn gọn — quy ước topic, envelope, quy tắc `Decimal`/UTC, upsert — cho ai cần tra nhanh khi code.

---

## 2. Data contracts

Ba contract Pydantic v2 dưới đây là cửa chất lượng duy nhất của pipeline — mọi envelope phải validate trước khi ghi Bronze/Silver/Gold. Nguồn chân lý: [`src/marketstream/contracts/mt5.py`](../../src/marketstream/contracts/mt5.py).

### 2.1. `TickContract` — báo giá bid/ask

| Field | Kiểu | Ràng buộc | Ghi chú |
|---|---|---|---|
| `broker` | `str` | ≥ 1 ký tự, normalize `.strip().lower()` | Nhãn broker để tách dữ liệu multi-broker |
| `symbol` | `str` | pattern `[A-Za-z0-9][A-Za-z0-9.\-#_]*`, normalize upper | VD: `XAUUSD`, `EURUSD` |
| `time_msc` | `int` | `> 0` | **Epoch ms UTC** — đã qua `mt5_mapper` từ broker wall-clock (mục 5) |
| `bid` / `ask` | `Decimal` | `>= 0`; model validator `ask >= bid` | Không bao giờ `float` |
| `last` | `Decimal` | `>= 0`, default `0` | Giá giao dịch cuối (nếu broker có) |
| `volume` | `Decimal` | `>= 0`, default `0` | Khối lượng tại tick |
| `flags` | `int` | `>= 0`, default `0` | Bit flags của MT5 (`TICK_FLAG_BID/ASK/LAST/VOLUME`) |
| `received_at_utc` | `datetime` | bắt buộc timezone-aware, convert về UTC | Thời điểm MarketStream nhận |

Derived properties: `event_time_utc` (từ `time_msc`), `spread = ask − bid`. Normalized Silver thêm `mid = (bid+ask)/2`.

### 2.2. `BarContract` — nến OHLC

| Field | Kiểu | Ràng buộc | Ghi chú |
|---|---|---|---|
| `broker`, `symbol` | `str` | như TickContract | — |
| `timeframe` | `Timeframe` enum | `M1…MN1` (21 giá trị), normalize upper | Xem `contracts.mt5.Timeframe` |
| `open_time_ms` / `close_time_ms` | `int` | `> 0`; validator `close_time_ms > open_time_ms` | UTC epoch ms; close do mapper suy ra theo timeframe |
| `open_price` / `high_price` / `low_price` / `close_price` | `Decimal` | `> 0` | Validator OHLC: `high >= max(open, close)`, `low <= min(open, close)`, `high >= low` |
| `tick_volume` | `int` | `>= 0` | Số tick trong bar |
| `real_volume` | `Decimal` | `>= 0`, default `0` | Khối lượng thực từ sàn |
| `spread` | `int` | `>= 0`, default `0` | Spread trung bình trong bar (point) |
| `is_closed` | `bool` | default `True` | Poller chỉ phát bar đã đóng |
| `received_at_utc` | `datetime` | timezone-aware → UTC | — |

Derived: `open_time_utc`, `close_time_utc`, `price_range`. Mapper tự tính `close_time_ms` cho cả **MN1** (cuối tháng, không cố định giây).

### 2.3. `SymbolSpec` — đặc tả hợp đồng instrument

| Field | Kiểu | Ràng buộc |
|---|---|---|
| `broker`, `description` | `str` | broker normalize lower |
| `symbol` | `str` | như trên |
| `digits` | `int` | `0..10` |
| `point`, `tick_size` | `Decimal` | `> 0` |
| `tick_value` | `Decimal` | `>= 0`, default `0` |
| `contract_size` | `Decimal` | `> 0` |
| `volume_min` / `volume_max` / `volume_step` | `Decimal` | `> 0`; validator `volume_max >= volume_min`, `volume_step <= volume_max` |
| `currency_profit` / `currency_margin` | `str` | ≤ 8 ký tự, normalize upper (VD `USD`) |

`SymbolSpec` dùng cho symbol discovery/validate khi connector khởi động (`ingestion/mt5_symbols.py`): symbol cấu hình mà broker không có → lỗi rõ ràng ngay lúc start, không đợi đến lúc dữ liệu trống.

### 2.4. Cửa validate & phân loại luồng

- `validate_mt5_event(envelope)` đọc `stream_type`/`type`/`event_type` (nếu có) để chọn tick/bar; không có thì **suy luận** từ field: có `timeframe`+`open_price` → bar, có `bid`+`ask` → tick; không suy ra được → lỗi.
- Alias chấp nhận: tick ← `tick|ticks|quote|quotes`; bar ← `bar|bars|candle|candles|ohlc`. Canonical sau validate: `tick` / `bar` (`mt5_stream_type_for_contract`).

## 3. Envelope chuẩn & ERD

### 3.1. Envelope chuẩn trên Redpanda

Mọi event trên topic đều là JSON envelope thống nhất (xây bởi [`ingestion/mt5_publisher.envelope_for_contract`](../../src/marketstream/ingestion/mt5_publisher.py)):

```json
{
  "event_id": "0f7d0e8c-…",
  "source": "mt5",
  "broker": "mt5",
  "symbol": "XAUUSD",
  "stream_type": "tick",
  "ingested_at_utc": "2026-12-24T10:00:00+00:00",
  "connection_id": "mt5-connector",
  "payload": {
    "broker": "mt5", "symbol": "XAUUSD",
    "time_msc": 1700000000000,
    "bid": "2000.10", "ask": "2000.30",
    "last": "2000.20", "volume": "1.5", "flags": 6,
    "received_at_utc": "2026-12-24T10:00:00+00:00"
  }
}
```

- `payload` là JSON-safe: `Decimal` → **chuỗi**, `datetime` → ISO-8601 UTC, `Enum` → giá trị (`Timeframe.M5` → `"M5"`).
- Topic key = symbol → mọi event một symbol vào cùng partition, giữ thứ tự.
- `stream_type` (`tick`|`bar`) là căn cứ routing topic, partition Bronze và label metrics.

### 3.2. ERD ba tầng

```mermaid
erDiagram
    RAW_MARKET_EVENT {
        string event_id PK "UUID — khóa dedupe khi compact"
        string source "mt5"
        string symbol "XAUUSD"
        string stream_type "tick | bar"
        bigint event_time_ms "time_msc (tick) hoặc open_time_ms (bar)"
        string ingested_at_utc "ISO-8601"
        string connection_id "mt5-connector"
        json raw_payload "Payload nguyên bản"
    }

    TICK_SILVER {
        string broker PK "PK (broker, symbol, time_msc)"
        string symbol PK
        bigint time_msc "Epoch ms UTC"
        timestamptz time_utc "Hypertable partition key"
        numeric bid "NUMERIC(18,8)"
        numeric ask "NUMERIC(18,8)"
        numeric spread "ask - bid"
        numeric mid "(bid+ask)/2"
        numeric last "NUMERIC(18,8)"
        numeric volume "NUMERIC(18,8)"
        int flags
        timestamptz ingested_at_utc
    }

    CANDLE_GOLD {
        string broker PK "PK (broker, symbol, timeframe, open_time_utc)"
        string symbol PK
        string timeframe PK "M1..MN1"
        bigint open_time_ms
        timestamptz open_time_utc "Hypertable partition key"
        bigint close_time_ms
        timestamptz close_time_utc
        numeric open_price "NUMERIC(18,8)"
        numeric high_price "NUMERIC(18,8)"
        numeric low_price "NUMERIC(18,8)"
        numeric close_price "NUMERIC(18,8)"
        bigint tick_volume
        numeric real_volume "NUMERIC(24,8)"
        numeric spread "NUMERIC(18,8), int từ MT5"
        boolean is_closed
        timestamptz ingested_at_utc
    }

    RAW_MARKET_EVENT ||--o{ TICK_SILVER : "validate + normalize_mt5_tick"
    RAW_MARKET_EVENT ||--o{ CANDLE_GOLD : "validate + normalize_mt5_bar"
```

### 3.3. DDL TimescaleDB

Nguồn chân lý: [`src/marketstream/storage/schema.sql`](../../src/marketstream/storage/schema.sql) — `ensure_schema()` chạy toàn bộ file khi processor khởi động.

```sql
-- SILVER: tick_silver
CREATE TABLE tick_silver (
    broker TEXT NOT NULL,
    symbol TEXT NOT NULL,
    time_msc BIGINT NOT NULL,          -- khóa tự nhiên (UTC ms)
    time_utc TIMESTAMPTZ NOT NULL,     -- hypertable key
    bid NUMERIC(18, 8) NOT NULL,
    ask NUMERIC(18, 8) NOT NULL,
    spread NUMERIC(18, 8) NOT NULL,
    mid NUMERIC(18, 8) NOT NULL,
    last NUMERIC(18, 8) NOT NULL,
    volume NUMERIC(18, 8) NOT NULL,
    flags INTEGER NOT NULL,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (broker, symbol, time_msc)
);
SELECT create_hypertable('tick_silver', 'time_utc', if_not_exists => TRUE);
CREATE INDEX tick_silver_symbol_time_utc_idx ON tick_silver (symbol, time_utc DESC);

-- GOLD: candle_gold
CREATE TABLE candle_gold (
    broker TEXT NOT NULL,
    symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL,           -- 'M1'..'MN1'
    open_time_ms BIGINT NOT NULL,
    open_time_utc TIMESTAMPTZ NOT NULL, -- hypertable key
    close_time_ms BIGINT NOT NULL,
    close_time_utc TIMESTAMPTZ NOT NULL,
    open_price NUMERIC(18, 8) NOT NULL,
    high_price NUMERIC(18, 8) NOT NULL,
    low_price NUMERIC(18, 8) NOT NULL,
    close_price NUMERIC(18, 8) NOT NULL,
    tick_volume BIGINT NOT NULL,
    real_volume NUMERIC(24, 8) NOT NULL,
    spread NUMERIC(18, 8) NOT NULL,
    is_closed BOOLEAN NOT NULL,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (broker, symbol, timeframe, open_time_utc)
);
SELECT create_hypertable('candle_gold', 'open_time_utc', if_not_exists => TRUE);
CREATE INDEX candle_gold_symbol_timeframe_time_idx
    ON candle_gold (symbol, timeframe, open_time_utc DESC);
```

**Lưu ý thiết kế:** PK có `broker` — cùng symbol ở hai broker không đè nhau; index phụ phục vụ query BFF `/api/v1/bars` theo `(symbol, timeframe, open_time_utc DESC)` với broker lọc bằng equality.

### 3.4. Partition layout Bronze

- Thư mục: `data/bronze/source=mt5/broker={broker}/symbol={SYM}/stream={tick|bar}/year=YYYY/month=MM/day=DD/hour=HH/`
- File: `events_<timestamp>_<uuid8>.parquet` (Snappy, schema `BRONZE_SCHEMA` 8 cột — xem `storage/bronze.py`); mỗi envelope = 1 row, **append-only**.
- Compaction (`jobs/compact.py`): gom theo ngày UTC và nhóm `(source, broker, symbol, stream)`, dedupe theo `event_id`, ghi atomic qua file `.tmp_*` rồi `os.replace`.

## 4. Idempotency semantics

*(Điền ở commit B4)*

## 5. Quy ước UTC hai lớp

*(Điền ở commit B4)*
