# 02 · Phạm vi & Yêu cầu kỹ thuật

## 1. Phạm vi triển khai MVP

- **Nguồn dữ liệu:** Binance Spot Public Market Data API.
  - Không yêu cầu API Key hay quyền giao dịch (hoàn toàn là public market data).
- **Cặp giao dịch (Symbol):** `BTCUSDT` duy nhất cho giai đoạn MVP để tối ưu hóa việc học sâu và kiểm soát tài nguyên máy.
- **Các luồng dữ liệu thời gian thực (Streams):**
  1. `btcusdt@trade`: Dữ liệu từng giao dịch khớp lệnh riêng lẻ.
  2. `btcusdt@kline_1m`: Dữ liệu nến 1 phút được cập nhật theo thời gian thực.
  3. `btcusdt@depth@100ms`: Luồng biến động sổ lệnh (Order Book depth diff) mỗi 100ms.
- **Luồng dữ liệu REST API:**
  - `GET /api/v3/depth?symbol=BTCUSDT&limit=1000`: Lấy snapshot 1000 mức giá sâu nhất để khởi tạo hoặc phục hồi Order Book L2.
  - `GET /api/v3/klines`: Phục vụ bootstrap dữ liệu lịch sử nến và đối soát (reconciliation) sau sự cố.

---

## 2. Yêu cầu chức năng chi tiết

### 2.1. Tầng Thu thập (Ingestion Layer)
- **Quản lý kết nối WebSocket:**
  - Thiết lập và duy trì luồng kết nối liên tục qua giao thức WebSocket bất đồng bộ (`asyncio`).
  - Gửi Ping/Pong Heartbeat định kỳ để giữ kết nối không bị ngắt bởi router/firewall.
  - Cơ chế tự phục hồi: Tự động kết nối lại khi đứt kết nối với chiến lược **Exponential Backoff** kết hợp **Random Jitter** để tránh thắt cổ chai mạng.
- **REST Bootstrap & Poller:**
  - Tải snapshot lịch sử ban đầu khi dịch vụ khởi động.
  - Tự động kích hoạt khi luồng xử lý phát hiện bị mất chuỗi cập nhật (Sequence Gap).

### 2.2. Tầng Đệm Thông điệp (Durable Message Buffer)
- Sử dụng **Redpanda** (chuẩn giao thức Kafka) làm bộ đệm bền vững (Durable Buffer) tách biệt hoàn toàn tầng Ingestion khỏi tầng Processing.
- Định hình các Topics:
  - `market.btc.raw-events`: Chứa toàn bộ raw JSON payload nhận từ Binance.
  - `market.btc.orderbook-diffs`: Chứa luồng diff cập nhật độ sâu sổ lệnh.
- Cơ chế gửi tin: Đảm bảo độ bền thông điệp (`acks=all` hoặc `acks=1`), ghi nhận offset rõ ràng.

### 2.3. Tầng Xử lý dòng (Stream Processing & State Management)
- **Chuẩn hóa dữ liệu (Normalization):**
  - Chuyển đổi toàn bộ mốc thời gian (Event Time, Trade Time) về định dạng UTC ISO-8601 hoặc Epoch Milliseconds chuẩn.
  - Chuẩn hóa kiểu dữ liệu số học: Giá và Khối lượng giao dịch bắt buộc sử dụng định dạng số chính xác cao (`Decimal`), loại trừ hoàn toàn sai số dấu phẩy động nhị phân (`float`).
- **Khử trùng lặp (Deduplication):**
  - Sử dụng Business Key duy nhất: `(source, symbol, trade_id)` cho trades và `(source, symbol, interval, open_time)` cho candles.
- **Bộ máy tái tạo Order Book L2 (Stateful Engine):**
  - Duy trì sổ lệnh gồm Top 1000 Bids và Top 1000 Asks trong bộ nhớ (In-memory sorted structure).
  - Áp dụng các sự kiện diff theo thứ tự Update ID (`U` - First Update ID, `u` - Final Update ID).
  - Nếu phát hiện `U > previous_u + 1`, lập tức đánh dấu trạng thái `DESYNCHRONIZED`, hủy state hiện tại và yêu cầu tải snapshot REST mới.

### 2.4. Tầng Lưu trữ Phân tầng (Medallion Storage)
- **Bronze Zone (Raw Layer):** Lưu nguyên vẹn JSON payload từ Binance kèm metadata vận hành (`ingested_at`, `run_id`, `connection_id`) dưới dạng append-only, phân vùng (partition) theo ngày/giờ.
- **Silver Zone (Curated Layer):** Dữ liệu đã được làm sạch, kiểm tra schema, ép kiểu chuẩn xác và loại bỏ trùng lặp.
- **Gold Zone (Analytics Mart):** Các bảng tổng hợp phục vụ truy vấn phân tích:
  - Bảng nến OHLCV hoàn chỉnh (đánh dấu nến đã đóng `is_closed=True`).
  - Bảng tổng hợp khối lượng (phân biệt rõ ràng giữa Base Volume tính bằng BTC và Quote Volume tính bằng USDT).
  - Bảng định kỳ lưu Snapshot trạng thái Order Book (chỉ số Spread, độ sâu thanh khoản Top 10 Bids/Asks).

### 2.5. Tầng Quan sát & Hiển thị (Observability & Serving)
- **Đo lường thời gian thực:**
  - Tốc độ nhận sự kiện (Events/sec).
  - Độ trễ xử lý (Processing Lag = `Now - Ingest Time`).
  - Độ tươi của dữ liệu (Data Freshness = `Now - Event Time`).
  - Số lần ngắt kết nối (Reconnect Count) và số lần bị Sequence Gap.
- **Dashboard trực quan:** Một giao diện web nhẹ (Streamlit) cho phép người dùng quan sát luồng trade đang chảy, biểu đồ nến 1m, trực quan hóa Order Book L2 và bảng điều khiển sức khỏe pipeline.

---

## 3. Yêu cầu phi chức năng (Non-Functional Requirements)

```mermaid
flowchart TD
    NFR["Yêu cầu phi chức năng"]
    NFR --> R1["Tính lặp lại (Idempotency)\nChạy lại không làm sai lệch số liệu"]
    NFR --> R2["Tính tự phục hồi (Resilience)\nTự reconnect và resync khi có sự cố"]
    NFR --> R3["Tính toàn vẹn (Integrity)\nKhông dùng float cho tiền tệ, kiểm tra schema"]
    NFR --> R4["Tính quan sát (Observability)\nĐo lường lag, throughput, log có cấu trúc"]
    NFR --> R5["Dễ dàng tái tạo (Portability)\n1 lệnh docker compose up chạy trên mọi máy"]
```

1. **Tính Idempotent (Idempotency):**
   - Bất kỳ tác vụ ghi hoặc tính toán lại nào khi chạy lặp lại trên cùng một tập dữ liệu đầu vào đều phải cho ra kết quả duy nhất, không tạo ra bản ghi thừa.
2. **Khả năng phục hồi (Resilience):**
   - Ứng dụng không bao giờ bị crash vĩnh viễn khi mạng rớt. Phải có timeout, retry và graceful shutdown.
3. **Bảo toàn độ chính xác tài chính (Financial Precision):**
   - Giá trị tiền tệ và số lượng tài sản phải dùng `Decimal(38, 18)` hoặc lưu chuỗi, không làm tròn sai số.
4. **Log có cấu trúc (Structured Logging):**
   - Toàn bộ log xuất ra định dạng JSON kèm context (`run_id`, `symbol`, `event_type`, `latency_ms`).
5. **Tiết kiệm tài nguyên (Resource Footprint):**
   - Toàn bộ Docker Compose stack phải chạy ổn định trên máy cá nhân với mức RAM chiếm dụng dưới **3GB**.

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
