# 04 · Mô hình dữ liệu

## 1. Triết lý kiến trúc Medallion (Bronze · Silver · Gold)

Hệ thống tuân thủ nghiêm ngặt mô hình kiến trúc Medallion Lakehouse tiêu chuẩn để đảm bảo khả năng **Replay (phát lại)**, **Audit (kiểm toán nguồn gốc)** và **Idempotent (chống trùng lặp)**:

```mermaid
flowchart LR
    A["Raw WebSocket/REST JSON"] -->|Append-only\nRaw Archive| B[("BRONZE ZONE\nraw_market_event\n(Payload nguyên bản + Metadata)")]
    B -->|Clean, Parse,\nDeduplicate, Cast| C[("SILVER ZONE\ntrade_silver\nkline_silver\n(Định dạng chuẩn, UTC, Decimal)")]
    C -->|Aggregate,\nState Machine| D[("GOLD ZONE\nohlcv_candle_gold\norder_book_snapshot_gold\nmarket_metrics_gold")]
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
        string trade_id PK "Trade ID từ Binance"
        string symbol "BTCUSDT"
        decimal price "Giá khớp lệnh (chính xác cao)"
        decimal quantity "Khối lượng BTC khớp"
        decimal quote_quantity "Giá trị USDT (price * quantity)"
        boolean is_buyer_maker "True nếu Buyer là Maker"
        bigint trade_time_ms "Thời điểm khớp lệnh"
        timestamp ingested_at_utc "Thời điểm ingest vào Silver"
    }

    OHLCV_CANDLE_GOLD {
        string candle_id PK "symbol_interval_open_time"
        string symbol "BTCUSDT"
        string interval "1m | 5m | 1h"
        bigint open_time_ms "Thời điểm mở nến"
        bigint close_time_ms "Thời điểm đóng nến"
        decimal open_price "Giá mở cửa"
        decimal high_price "Giá cao nhất"
        decimal low_price "Giá thấp nhất"
        decimal close_price "Giá đóng cửa"
        decimal base_volume "Tổng khối lượng giao dịch (BTC)"
        decimal quote_volume "Tổng giá trị giao dịch (USDT)"
        int trade_count "Số lượng giao dịch trong nến"
        boolean is_closed "True: nến đã đóng; False: nến tạm thời"
    }

    ORDER_BOOK_SNAPSHOT_GOLD {
        string snapshot_id PK "UUID snapshot"
        string symbol "BTCUSDT"
        bigint last_update_id "Sequence ID cuối cùng"
        timestamp snapshot_time_utc "Thời điểm chụp snapshot"
        decimal best_bid_price "Giá mua cao nhất"
        decimal best_bid_qty "Khối lượng mua tại best bid"
        decimal best_ask_price "Giá bán thấp nhất"
        decimal best_ask_qty "Khối lượng bán tại best ask"
        decimal spread "Chênh lệch giá (best_ask - best_bid)"
        decimal mid_price "(best_ask + best_bid) / 2"
        json top_10_bids "Top 10 bước giá mua [[p, q], ...]"
        json top_10_asks "Top 10 bước giá bán [[p, q], ...]"
        string sync_status "SYNCHRONIZED | DESYNCHRONIZED"
    }

    INGESTION_METRIC_LOG {
        string log_id PK "UUID log"
        string run_id "ID phiên chạy của worker"
        timestamp timestamp_utc "Thời điểm ghi nhận metric"
        int events_received "Số event nhận từ WebSocket"
        int events_written "Số event ghi thành công"
        int events_dropped "Số event bị loại (lỗi schema)"
        int reconnect_count "Số lần kết nối lại"
        int sequence_gaps "Số lần phát hiện gap orderbook"
        float freshness_lag_ms "Độ trễ thời gian thực (ms)"
    }

    RAW_MARKET_EVENT ||--o| TRADE_SILVER : "transforms to"
    RAW_MARKET_EVENT ||--o| OHLCV_CANDLE_GOLD : "aggregates to"
    RAW_MARKET_EVENT ||--o| ORDER_BOOK_SNAPSHOT_GOLD : "reconstructs to"
    RAW_MARKET_EVENT ||--o| INGESTION_METRIC_LOG : "monitored by"
```

---

## 3. Đặc tả chi tiết từng bảng dữ liệu (Data Dictionary)

### 3.1. Bảng `raw_market_event` (Bronze Layer)
- **Mục đích:** Lưu trữ bản sao bất biến của sự kiện thô. Nếu logic nghiệp vụ ở Silver/Gold có lỗi hoặc thay đổi, ta có thể replay lại từ bảng này.
- **Cấu trúc lưu trữ:** Phân vùng theo thư mục thời gian: `bronze/year=YYYY/month=MM/day=DD/hour=HH/*.parquet` hoặc bản ghi cơ sở dữ liệu.
- **Ràng buộc:** Append-only, không bao giờ UPDATE hoặc DELETE bản ghi ở tầng này.

### 3.2. Bảng `trade_silver` (Silver Layer)
- **Mục đích:** Dữ liệu giao dịch đã chuẩn hóa, sẵn sàng cho các phép tính tài chính.
- **Primary Key:** `(symbol, trade_id)` — Đảm bảo tính idempotent khi chạy lại pipeline.
- **Quy tắc kiểu dữ liệu:**
  - `price`: `DECIMAL(18, 8)` (BTCUSDT có 8 chữ số thập phân tối đa).
  - `quantity`: `DECIMAL(18, 8)`.
  - `quote_quantity`: `DECIMAL(24, 8)`.
  - Tuyệt đối không dùng kiểu `FLOAT` hoặc `DOUBLE` để tránh sai số dấu phẩy động nhị phân.

### 3.3. Bảng `ohlcv_candle_gold` (Gold Layer)
- **Mục đích:** Phục vụ vẽ biểu đồ nến kỹ thuật và phân tích xu hướng.
- **Primary Key:** `(symbol, interval, open_time_ms)`.
- **Cơ chế cập nhật (Upsert Logic):**
  - Trong lúc cây nến chưa kết thúc (`is_closed = False`), mỗi event kline mới sẽ cập nhật đè (Upsert) lên bản ghi này.
  - Khi sàn Binance gửi event đóng nến (`is_closed = True`), bản ghi được đánh dấu là chốt dữ liệu vĩnh viễn (Finalized).

### 3.4. Bảng `order_book_snapshot_gold` (Gold Layer)
- **Mục đích:** Lưu ảnh chụp sổ lệnh theo chu kỳ (ví dụ mỗi 1 giây hoặc mỗi 5 giây) để theo dõi độ sâu thanh khoản (market depth) và chênh lệch giá mua bán (spread).
- **Ràng buộc:** Chỉ được ghi dữ liệu khi `sync_status = 'SYNCHRONIZED'`. Nếu đang trong quá trình resync do sequence gap, không phát hành bản ghi mới.

---

## 4. Hợp đồng dữ liệu & Kiểm tra chất lượng (Data Contract & Validation Rules)

Mỗi sự kiện trước khi được chuyển từ tầng Bronze lên Silver đều phải vượt qua bộ lọc **Pydantic Data Contract**:

```python
# Ví dụ về Data Contract cho Trade Event
from pydantic import BaseModel, Field
from decimal import Decimal
from datetime import datetime

class BinanceTradeContract(BaseModel):
    event_type: str = Field(alias="e", regex="^trade$")
    event_time: int = Field(alias="E", gt=0)
    symbol: str = Field(alias="s", regex="^BTCUSDT$")
    trade_id: int = Field(alias="t", gt=0)
    price: Decimal = Field(alias="p", gt=Decimal(0))
    quantity: Decimal = Field(alias="q", gt=Decimal(0))
    trade_time: int = Field(alias="T", gt=0)
    is_buyer_maker: bool = Field(alias="m")

    class Config:
        populate_by_name = True
```

**Các quy tắc Data Quality bắt buộc:**
1. **Timestamp Check:** $T_{event} \le T_{ingest} + 5000\text{ms}$ (cho phép sai lệch đồng hồ tối đa 5 giây, không chấp nhận timestamp trong tương lai xa).
2. **Price Range Check:** Giá `BTCUSDT` phải nằm trong ngưỡng hợp lý (ví dụ: $1,000 < P < $1,000,000), loại bỏ các dữ liệu rác/hỏng.
3. **Volume Consistency:** Khối lượng giao dịch `quantity` và `price` phải luôn là số dương lớn hơn 0.
