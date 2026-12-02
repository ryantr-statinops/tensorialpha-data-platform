# 04 · Mô hình dữ liệu & Hợp đồng dữ liệu

## 1. Triết lý kiến trúc Medallion (Bronze · Silver · Gold)

Hệ thống tuân thủ mô hình kiến trúc Medallion để đảm bảo khả năng **Replay (phát lại)**, **Audit (kiểm toán nguồn gốc)** và **Idempotent (chống trùng lặp)**:

```mermaid
flowchart LR
    A["Raw WebSocket/REST JSON"] -->|Append-only\nRaw Archive| B[("BRONZE ZONE (Local Parquet)\ndata/bronze/year=.../hour=...\n(Payload nguyên bản + Metadata)")]
    B -->|Clean, Parse,\nDeduplicate, Cast| C[("SILVER ZONE (TimescaleDB)\ntrade_silver\n(Định dạng chuẩn, UTC, DECIMAL)")]
    C -->|Aggregate,\nState Machine| D[("GOLD ZONE (TimescaleDB)\nohlcv_candle_gold\norder_book_snapshot_gold")]
```

---

## 2. Sơ đồ thực thể dữ liệu (Entity Relationship Diagram - ERD)

```mermaid
erDiagram
    RAW_MARKET_EVENT {
        string event_id PK "UUID duy nhất"
        string source "binance_spot"
        string symbol "BTCUSDT"
        string stream_type "trade | kline | depth"
        bigint event_time_ms "Timestamp tại sàn (ms)"
        timestamp ingested_at_utc "Thời điểm lưu hệ thống (UTC)"
        string connection_id "ID phiên kết nối WebSocket"
        json raw_payload "Toàn bộ JSON gốc từ sàn"
    }

    TRADE_SILVER {
        bigint trade_id PK "Trade ID từ Binance"
        string symbol PK "BTCUSDT"
        decimal price "Giá khớp lệnh DECIMAL(18,8)"
        decimal quantity "Khối lượng BTC khớp DECIMAL(18,8)"
        decimal quote_quantity "Giá trị USDT DECIMAL(24,8)"
        boolean is_buyer_maker "True nếu Buyer là Maker"
        bigint trade_time_ms "Thời điểm khớp lệnh (ms)"
        timestamp trade_time_utc "Thời điểm khớp lệnh (UTC, partition key)"
        timestamp ingested_at_utc "Thời điểm ingest vào Silver"
    }

    OHLCV_CANDLE_GOLD {
        string symbol PK "BTCUSDT"
        string interval PK "1m | 5m | 1h"
        bigint open_time_ms PK "Thời điểm mở nến (ms)"
        timestamp open_time_utc "Thời điểm mở nến (UTC, partition key)"
        bigint close_time_ms "Thời điểm đóng nến (ms)"
        decimal open_price "Giá mở cửa"
        decimal high_price "Giá cao nhất"
        decimal low_price "Giá thấp nhất"
        decimal close_price "Giá đóng cửa"
        decimal base_volume "Tổng khối lượng BTC"
        decimal quote_volume "Tổng giá trị USDT"
        int trade_count "Số lượng giao dịch trong nến"
        boolean is_closed "True: nến đã đóng; False: nến tạm thời"
    }

    ORDER_BOOK_SNAPSHOT_GOLD {
        string snapshot_id PK "UUID snapshot"
        string symbol "BTCUSDT"
        bigint last_update_id "Sequence ID cuối cùng"
        timestamp snapshot_time_utc "Thời điểm chụp snapshot (UTC, partition key)"
        decimal best_bid_price "Giá mua cao nhất"
        decimal best_bid_qty "Khối lượng mua tại best bid"
        decimal best_ask_price "Giá bán thấp nhất"
        decimal best_ask_qty "Khối lượng bán tại best ask"
        decimal spread "Chênh lệch giá (best_ask - best_bid)"
        decimal mid_price "(best_ask + best_bid) / 2"
        jsonb top_10_bids "Top 10 bước giá mua [[p, q], ...]"
        jsonb top_10_asks "Top 10 bước giá bán [[p, q], ...]"
        string sync_status "SYNCHRONIZED | DESYNCHRONIZED"
    }

    RAW_MARKET_EVENT ||--o| TRADE_SILVER : "transforms to"
    RAW_MARKET_EVENT ||--o| OHLCV_CANDLE_GOLD : "aggregates to"
    RAW_MARKET_EVENT ||--o| ORDER_BOOK_SNAPSHOT_GOLD : "reconstructs to"
```

> [!NOTE]
> Các chỉ số vận hành (`events_ingested_total`, `events_dropped_total`, `websocket_reconnects_total`, `orderbook_sequence_gaps_total`, `data_freshness_seconds`) được export qua **Prometheus `/metrics`** và trực quan hóa trên **Grafana**.

---

## 3. Đặc tả chi tiết từng bảng dữ liệu (Data Dictionary)

### 3.1. `raw_market_event` (Bronze Layer — Local Parquet)
- **Mục đích:** Lưu trữ bản sao bất biến của sự kiện thô để phục vụ Audit và Replay khi logic ở Silver/Gold thay đổi.
- **Cấu trúc lưu trữ:** Phân vùng thư mục thời gian `data/bronze/year=YYYY/month=MM/day=DD/hour=HH/*.parquet` (Snappy compression).
- **Ràng buộc:** Append-only, không bao giờ UPDATE hoặc DELETE bản ghi ở tầng này.

### 3.2. `trade_silver` (Silver Layer — TimescaleDB Hypertable)
- **Mục đích:** Dữ liệu giao dịch đã chuẩn hóa, sẵn sàng cho các phép tính tài chính.
- **Primary Key:** `(symbol, trade_id, trade_time_utc)` (TimescaleDB yêu cầu cột partition `trade_time_utc` nằm trong PK/Unique index) — Đảm bảo tính idempotent khi `ON CONFLICT DO NOTHING`.
- **Quy tắc kiểu dữ liệu:**
  - `price`: `NUMERIC(18, 8)`
  - `quantity`: `NUMERIC(18, 8)`
  - `quote_quantity`: `NUMERIC(24, 8)`
  - Tuyệt đối không dùng `FLOAT` hoặc `DOUBLE PRECISION`.

### 3.3. `ohlcv_candle_gold` (Gold Layer — TimescaleDB Hypertable)
- **Mục đích:** Phục vụ vẽ biểu đồ nến kỹ thuật và phân tích xu hướng.
- **Primary Key:** `(symbol, interval, open_time_utc)`.
- **Cơ chế cập nhật (Upsert Logic):**
  - Trong lúc cây nến chưa kết thúc (`is_closed = False`), mỗi event kline mới sẽ `ON CONFLICT DO UPDATE` lên bản ghi này.
  - Khi sàn Binance gửi event đóng nến (`is_closed = True`), bản ghi được chốt dữ liệu (`Finalized`).

### 3.4. `order_book_snapshot_gold` (Gold Layer — TimescaleDB Hypertable)
- **Mục đích:** Lưu ảnh chụp sổ lệnh theo chu kỳ (ví dụ mỗi 1 giây) để theo dõi độ sâu thanh khoản và spread.
- **Ràng buộc:** Chỉ được ghi dữ liệu khi `sync_status = 'SYNCHRONIZED'`. Nếu đang resync do sequence gap, không phát hành bản ghi mới.

---

## 4. Hợp đồng dữ liệu & Kiểm tra chất lượng (Pydantic v2 Data Contracts)

Mỗi sự kiện trước khi đi vào tầng Silver đều phải vượt qua bộ lọc **Pydantic v2 Data Contract**:

```python
from decimal import Decimal
from pydantic import BaseModel, ConfigDict, Field


class BinanceTradeContract(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    event_type: str = Field(alias="e", pattern=r"^trade$")
    event_time: int = Field(alias="E", gt=0)
    symbol: str = Field(alias="s", pattern=r"^BTCUSDT$")
    trade_id: int = Field(alias="t", gt=0)
    price: Decimal = Field(alias="p", gt=Decimal("0"))
    quantity: Decimal = Field(alias="q", gt=Decimal("0"))
    trade_time: int = Field(alias="T", gt=0)
    is_buyer_maker: bool = Field(alias="m")
```

**Các quy tắc Data Quality bắt buộc:**
1. **Timestamp Check:** $T_{event} \le T_{ingest} + 5000\text{ms}$ (cho phép sai lệch đồng hồ tối đa 5 giây, không chấp nhận timestamp trong tương lai xa).
2. **Price Range Check:** Giá `BTCUSDT` phải nằm trong ngưỡng hợp lý (ví dụ: $1,000 < P < $1,000,000), loại bỏ dữ liệu rác/hỏng.
3. **Volume Consistency:** `quantity` và `price` phải luôn là `Decimal > 0`.
