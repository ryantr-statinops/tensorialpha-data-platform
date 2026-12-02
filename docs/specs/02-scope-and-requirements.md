# 02 · Phạm vi & Yêu cầu kỹ thuật

## 1. Phạm vi triển khai MVP

- **Nguồn dữ liệu:** Binance Spot Public Market Data API (không yêu cầu API Key).
- **Cặp giao dịch (Symbol):** `BTCUSDT` duy nhất cho giai đoạn MVP để tối ưu hóa việc học sâu và kiểm soát tài nguyên máy.
- **Các luồng dữ liệu thời gian thực (WebSocket Streams):**
  1. `btcusdt@trade`: Dữ liệu từng giao dịch khớp lệnh riêng lẻ.
  2. `btcusdt@kline_1m`: Dữ liệu nến 1 phút được cập nhật theo thời gian thực.
  3. `btcusdt@depth@100ms`: Luồng biến động sổ lệnh (Order Book depth diff) mỗi 100ms.
- **Luồng dữ liệu REST API:**
  - `GET /api/v3/depth?symbol=BTCUSDT&limit=1000`: Lấy snapshot 1000 mức giá sâu nhất để khởi tạo hoặc phục hồi Order Book L2.
  - `GET /api/v3/klines`: Phục vụ bootstrap dữ liệu lịch sử nến và đối soát (reconciliation) sau sự cố.

---

## 2. Yêu cầu chức năng chi tiết

### 2.1. Tầng Thu thập (Ingestion Layer)
- **Quản lý kết nối WebSocket (`asyncio` + `websockets`):**
  - Duy trì luồng kết nối liên tục bất đồng bộ.
  - Gửi Ping/Pong Heartbeat định kỳ để giữ kết nối không bị ngắt bởi router/firewall.
  - Tự động kết nối lại khi đứt kết nối với chiến lược **Exponential Backoff** kết hợp **Random Jitter**.
- **REST Bootstrap & Poller (`aiohttp`):**
  - Tải snapshot lịch sử ban đầu khi dịch vụ khởi động.
  - Tự động kích hoạt khi luồng xử lý phát hiện bị mất chuỗi cập nhật (Sequence Gap).

### 2.2. Tầng Đệm Thông điệp (Durable Message Buffer)
- Sử dụng **Redpanda** (tương thích 100% Kafka API) làm bộ đệm bền vững tách biệt hoàn toàn Ingestion khỏi Processing.
- Client Python: **`aiokafka`** (native async cho `asyncio`).
- **Topics chuẩn hóa (mỗi topic 1 partition cho `BTCUSDT` để đảm bảo thứ tự tuyệt đối):**
  - `market.btcusdt.trades`
  - `market.btcusdt.klines`
  - `market.btcusdt.depth-diffs`
- Cơ chế gửi tin: Đảm bảo độ bền thông điệp (`acks="all"` hoặc `acks=1`), ghi nhận offset rõ ràng.

### 2.3. Tầng Xử lý dòng (Stream Processing & State Management)
- **Chuẩn hóa dữ liệu (Normalization):**
  - Chuyển đổi toàn bộ mốc thời gian (`Event Time`, `Trade Time`) về UTC ISO-8601 hoặc Epoch Milliseconds chuẩn.
  - Chuẩn hóa kiểu dữ liệu số học: Giá và Khối lượng giao dịch bắt buộc sử dụng **`Decimal`**, loại trừ hoàn toàn `float`.
- **Khử trùng lặp (Deduplication):**
  - Sử dụng Business Key duy nhất: `(symbol, trade_id)` cho trades và `(symbol, interval, open_time_ms)` cho candles.
- **Bộ máy tái tạo Order Book L2 (Stateful Engine):**
  - Duy trì sổ lệnh gồm Top 1000 Bids và Top 1000 Asks trong bộ nhớ.
  - Áp dụng các sự kiện diff theo thứ tự Update ID (`U` - First Update ID, `u` - Final Update ID).
  - Nếu phát hiện `U > previous_u + 1`, lập tức đánh dấu trạng thái `DESYNCHRONIZED`, hủy state hiện tại và yêu cầu tải snapshot REST mới.

### 2.4. Tầng Lưu trữ Phân tầng (Medallion Storage)
- **Bronze Zone (Local Parquet):** Lưu nguyên vẹn JSON payload từ Binance kèm metadata vận hành (`ingested_at_utc`, `run_id`, `connection_id`) dưới dạng append-only `.parquet` (Snappy compression), phân vùng `data/bronze/year=YYYY/month=MM/day=DD/hour=HH/`.
- **Silver Zone (TimescaleDB):** Dữ liệu đã làm sạch, kiểm tra schema Pydantic v2, ép kiểu `DECIMAL` và loại bỏ trùng lặp (`trade_silver`).
- **Gold Zone (TimescaleDB):** Các bảng tổng hợp hypertable phục vụ truy vấn phân tích:
  - `ohlcv_candle_gold`: Nến OHLCV hoàn chỉnh (đánh dấu nến đã đóng `is_closed=True`), tách biệt `base_volume` (BTC) và `quote_volume` (USDT).
  - `order_book_snapshot_gold`: Ảnh chụp định kỳ sổ lệnh (Spread, Mid Price, Top 10 Bids/Asks).

### 2.5. Tầng Quan sát & Hiển thị (Observability & Serving)
- **Prometheus + Grafana:**
  - `ingestion` và `processor` export endpoint `/metrics` cho Prometheus scrape định kỳ.
  - Grafana hiển thị dashboard sức khỏe hệ thống: Events/sec, Ingestion/Processing Lag, Data Freshness, Reconnect Count, Sequence Gaps.
- **Streamlit Dashboard:** Giao diện trực quan nhẹ cho người dùng quan sát luồng trade đang chảy, biểu đồ nến 1m và độ sâu Order Book L2 đọc trực tiếp từ TimescaleDB.

---

## 3. Yêu cầu phi chức năng (Non-Functional Requirements)

```mermaid
flowchart TD
    NFR["Yêu cầu phi chức năng"]
    NFR --> R1["Tính lặp lại (Idempotency)\nChạy lại không làm sai lệch số liệu"]
    NFR --> R2["Tính tự phục hồi (Resilience)\nTự reconnect và resync khi có sự cố"]
    NFR --> R3["Tính toàn vẹn (Integrity)\nKhông dùng float cho tiền tệ, kiểm tra schema"]
    NFR --> R4["Tính quan sát (Observability)\nPrometheus + Grafana + Structlog JSON"]
    NFR --> R5["Dễ dàng tái tạo (Portability)\n1 lệnh docker compose up chạy trên mọi máy"]
```

1. **Tính Idempotent (Idempotency):** Chạy lặp lại trên cùng một tập dữ liệu đầu vào phải cho ra kết quả duy nhất (dùng `ON CONFLICT` upsert ở TimescaleDB).
2. **Khả năng phục hồi (Resilience):** Không crash vĩnh viễn khi rớt mạng; có timeout, retry và graceful shutdown.
3. **Bảo toàn độ chính xác tài chính (Financial Precision):** Dùng `Decimal` / `DECIMAL(18, 8)` / `DECIMAL(24, 8)`, tuyệt đối không dùng `FLOAT`.
4. **Log có cấu trúc (Structured Logging):** Toàn bộ log xuất ra JSON qua `structlog` kèm context (`run_id`, `symbol`, `event_type`, `latency_ms`).
5. **Tiết kiệm tài nguyên (Resource Footprint):** Toàn bộ Docker Compose stack chạy ổn định trên máy cá nhân với mức RAM chiếm dụng dưới **3GB**.

---

## 4. Bảng chỉ tiêu chất lượng dịch vụ dữ liệu (Data SLAs / SLOs)

| Chỉ số | Mục tiêu cam kết (SLO) | Cách đo lường |
|---|---|---|
| **Data Freshness (Trades)** | < 1,000 ms (P95) | `Current Timestamp - Trade Event Timestamp` |
| **Data Freshness (Candles)** | < 2,000 ms (P95) | `Current Timestamp - Kline Close Timestamp` |
| **Ingestion Lag** | < 200 ms | Chênh lệch giữa thời điểm ghi nhận tại broker và thời điểm ingest |
| **Duplicate Rate (Silver/Gold)** | **0%** | Kiểm tra `COUNT(*) - COUNT(DISTINCT business_key)` |
| **Order Book Resync Time** | < 3,000 ms | Thời gian từ lúc phát hiện Sequence Gap đến khi khôi phục L2 State |
| **Local Resource Consumption** | RAM < 3 GB, CPU < 50% | Đo lường bằng `docker stats` |
