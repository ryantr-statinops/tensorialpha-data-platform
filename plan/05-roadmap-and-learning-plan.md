# 05 · Lộ trình & Kế hoạch học tập cùng AI Agent

Tài liệu này vạch ra lộ trình 5 Sprint triển khai dự án **MarketStream** từ số 0 đến một Showcase hoàn chỉnh, đồng thời cung cấp phương pháp tương tác để người học **làm chủ hoàn toàn kiến thức Data Engineering** khi đồng hành cùng AI Agent.

---

## 1. Phương pháp học 1-on-1 với AI Agent: 4 Bước làm chủ kiến thức

Để tránh bẫy *"AI viết hết code, người học không hiểu gì"*, mỗi tính năng trong từng Sprint bắt buộc phải tuân theo chu trình 4 bước:

```text
[BƯỚC 1: Concept & Trade-offs] ──> [BƯỚC 2: Blueprint & Contract] ──> [BƯỚC 3: Implementation & Review] ──> [BƯỚC 4: Chaos & Debug Test]
```

1. **Bước 1: Nắm chắc Concept & So sánh Trade-off trước khi code**
   - AI Agent sẽ đóng vai trò **Senior Tech Lead**: Giải thích bản chất công nghệ, cơ chế hoạt động tầng thấp, và tại sao chọn giải pháp này thay vì giải pháp khác.
2. **Bước 2: Thống nhất Blueprint & Data Contract**
   - Thống nhất cấu trúc thư mục, interface hàm, schema dữ liệu, kiểu dữ liệu và các mã lỗi có thể gặp trước khi bắt tay viết code.
3. **Bước 3: AI Co-pilot & Bạn là Code Owner**
   - AI cung cấp code mẫu từng phần kèm giải thích từng dòng logic trọng yếu; bạn tự tay chạy, cấu hình và đặt câu hỏi phản biện về từng đoạn code chưa rõ.
4. **Bước 4: Chaos Testing (Thực hành phá vỡ hệ thống để học Debug)**
   - Cố tình mô phỏng lỗi thực tế (ngắt mạng, gửi payload sai, ép sequence gap) để quan sát cơ chế tự phục hồi của hệ thống.

---

## 2. Chi tiết 5 Sprint triển khai

```mermaid
flowchart TD
    S1["Sprint 1: Setup Docker & Ingestion Engine\n(Asyncio, WebSocket Resilience, Logging)"] --> S2["Sprint 2: Redpanda Broker & Data Contracts\n(Topics, Partitions, Consumer Groups, Pydantic)"]
    S2 --> S3["Sprint 3: Stateful Engine & Order Book L2\n(In-Memory State, Sequence Verification, Resync)"]
    S3 --> S4["Sprint 4: Medallion Storage Layer\n(Bronze Parquet, Silver/Gold DuckDB/TimescaleDB)"]
    S4 --> S5["Sprint 5: Observability, UI & Portfolio Polish\n(Streamlit Dashboard, Freshness Lag, README Showcase)"]
```

---

### Sprint 1: Môi trường Docker & WebSocket Ingestion Resilience
- **Mục tiêu kỹ thuật:** Thiết lập môi trường Docker Compose cơ bản; xây dựng Ingestion Worker kết nối WebSocket Binance Spot thu thập stream `BTCUSDT` có cơ chế tự phục hồi khi rớt mạng.
- **Kiến thức DE cốt lõi cần học:**
  - Lập trình bất đồng bộ (Asynchronous I/O) với Python `asyncio`.
  - Giao thức WebSocket: Handshake HTTP 101, Frame, Ping/Pong Heartbeat.
  - Thuật toán Exponential Backoff và Random Jitter để chống "thắt cổ chai" mạng khi reconnect.
  - Structured Logging dạng JSON (`structlog`).
- **Thử nghiệm Chaos Engineering:**
  - Cố tình tắt Wi-Fi hoặc ngắt mạng máy tính trong 30 giây -> Quan sát worker ghi nhận log retry, tăng dần thời gian chờ và tự phục hồi khi có mạng trở lại.

---

### Sprint 2: Redpanda Message Broker & Data Contracts
- **Mục tiêu kỹ thuật:** Tích hợp Redpanda vào Docker Compose; tạo Producer đẩy raw event vào các Topics; xây dựng Data Contract với Pydantic để kiểm tra tính hợp lệ của schema.
- **Kiến thức DE cốt lõi cần học:**
  - Khái niệm nền tảng của Distributed Message Log: Topic, Partition, Offset, Consumer Group.
  - Sự khác biệt giữa `at-most-once`, `at-least-once` và `exactly-once` delivery semantics.
  - Khái niệm Data Contract: Ngăn chặn dữ liệu rác/lỗi schema xâm nhập vào sâu trong pipeline.
- **Thử nghiệm Chaos Engineering:**
  - Gửi thử một thông điệp chứa giá âm hoặc chuỗi sai định dạng -> Kiểm tra cơ chế Pydantic bắt lỗi và đẩy vào Dead-Letter-Queue (hoặc ghi log dropped).

---

### Sprint 3: Stateful Stream Processing & Thuật toán Order Book L2
- **Mục tiêu kỹ thuật:** Xây dựng Consumer đọc từ Redpanda, cài đặt thuật toán ghép REST Snapshot với WebSocket Depth Diff để duy trì cuốn sổ lệnh Top 1000 Bids/Asks chính xác theo thời gian thực.
- **Kiến thức DE cốt lõi cần học:**
  - Xử lý dòng có trạng thái (Stateful Stream Processing) trong bộ nhớ.
  - Cơ chế xác minh tính liên tục của chuỗi dữ liệu (Sequence Continuity: $U \le \text{prev\_u} + 1$).
  - Reconciliation pattern: Kết hợp dữ liệu Batch (REST Snapshot) và Stream (Diffs).
- **Thử nghiệm Chaos Engineering:**
  - Cố tình bỏ qua (drop) một event diff ngẫu nhiên để tạo Sequence Gap nhân tạo -> Kiểm tra xem Engine có phát hiện ra gap, chuyển trạng thái `DESYNCHRONIZED`, và tự động gọi REST API để kéo snapshot mới về dựng lại không.

---

### Sprint 4: Lưu trữ phân tầng Medallion & SQL Modeling
- **Mục tiêu kỹ thuật:** Triển khai 3 tầng lưu trữ Bronze, Silver, Gold; lưu raw events ra file Parquet; nạp dữ liệu sạch vào DuckDB hoặc PostgreSQL/TimescaleDB; viết câu lệnh SQL tổng hợp nến 1m, 5m và tính toán VWAP.
- **Kiến thức DE cốt lõi cần học:**
  - Kiến trúc Medallion Lakehouse (Bronze immutable, Silver curated, Gold aggregated).
  - Tối ưu định dạng lưu trữ dạng cột (Columnar Storage) với Apache Parquet và Snappy compression.
  - Kiểu dữ liệu số học tài chính: Tại sao không bao giờ dùng `FLOAT` trong bảng kế toán/giao dịch.
  - Kỹ thuật Upsert (Merge on Read / Write) và Idempotent writes trong cơ sở dữ liệu thời gian.
- **Thử nghiệm Chaos Engineering:**
  - Chạy lại pipeline nạp dữ liệu cho cùng một khoảng thời gian 2 lần liên tiếp -> Kiểm tra số lượng bản ghi trong tầng Silver/Gold có bị tăng gấp đôi hay không (kiểm tra tính Idempotent).

---

### Sprint 5: Data Observability, Dashboard & Hoàn thiện Portfolio Showcase
- **Mục tiêu kỹ thuật:** Xây dựng Streamlit Dashboard trực quan hóa sổ lệnh L2, biểu đồ nến thời gian thực và bảng điều khiển đo lường độ trễ (Lag/Freshness); hoàn thiện `README.md` chính của repository phục vụ CV.
- **Kiến thức DE cốt lõi cần học:**
  - 5 trụ cột của Data Observability: Freshness, Volume, Schema, Distribution, Lineage.
  - Kỹ thuật tính toán Processing Lag và End-to-End Latency.
  - Đóng gói sản phẩm: Makefile, Docker Compose profile, Healthcheck, hướng dẫn chạy 1-click.
- **Đầu ra hoàn thành dự án:**
  - Video/GIF demo ngắn hoạt động của toàn bộ pipeline trên local.
  - Repository GitHub sạch sẽ, commit rõ ràng theo từng sprint, tài liệu kiến trúc chuẩn quốc tế.
