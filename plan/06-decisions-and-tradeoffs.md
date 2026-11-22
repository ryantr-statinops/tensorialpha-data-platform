# 06 · Quyết định kỹ thuật & Đánh đổi (ADR)

Tài liệu này ghi lại các **Bản ghi Quyết định Kiến trúc (Architecture Decision Records - ADR)**. Trong kỹ thuật dữ liệu, không có giải pháp nào là hoàn hảo tuyệt đối, chỉ có giải pháp phù hợp nhất với mục tiêu học tập, tài nguyên máy tính và phạm vi dự án.

---

## 1. Danh sách các quyết định kiến trúc (ADR)

### ADR-001: Lựa chọn Redpanda thay vì Apache Kafka chuẩn (JVM) hoặc Redis Streams
- **Bối cảnh:** Cần một Durable Message Buffer để tách rời tầng Ingestion khỏi tầng Processing, có khả năng replay tin nhắn và hỗ trợ Consumer Groups.
- **Các phương án xem xét:**
  1. *Apache Kafka chuẩn (JVM/Confluent):* Chuẩn mực công nghiệp nhưng ngốn RAM (tối thiểu 1.5–2GB cho JVM + Zookeeper/KRaft), khởi động chậm trên máy local.
  2. *Redis Streams:* Rất nhẹ, nhưng cú pháp API và cơ chế Consumer Group khác biệt với chuẩn Kafka, giảm giá trị học tập phỏng vấn DE.
  3. *Redpanda:* Viết bằng C++, tương thích 100% với giao thức Kafka API, không cần JVM/Zookeeper, khởi động dưới 1 giây, tốn chưa đến 400MB RAM.
- **Quyết định:** Chọn **Redpanda (Single-Node Docker)**.
- **Đánh đổi & Giá trị:** Bạn học và viết mã nguồn với thư viện Python Kafka (`kafka-python` hoặc `confluent-kafka`) hoàn toàn chuẩn chỉnh như Kafka doanh nghiệp, nhưng máy chạy cực êm và mát.

---

### ADR-002: Lựa chọn DuckDB / TimescaleDB cho Curated Storage thay vì ClickHouse Cluster hoặc Hadoop
- **Bối cảnh:** Cần lưu trữ bảng Silver/Gold phục vụ truy vấn phân tích, vẽ nến OHLCV và tính toán metrics.
- **Các phương án xem xét:**
  1. *Hadoop HDFS / Apache Spark:* Quá cồng kềnh, cấu hình phức tạp, lãng phí tài nguyên máy cá nhân cho một dự án 1 cặp tiền tệ.
  2. *ClickHouse Cluster:* Engine phân tích hàng đầu hiện nay, nhưng việc vận hành cluster trên máy cá nhân làm phân tán trọng tâm học tập.
  3. *DuckDB:* Động cơ OLAP nhúng số 1 hiện nay cho Python/Data, tốc độ truy vấn Parquet cực nhanh, không cần server daemon, tối ưu hoàn hảo cho máy cá nhân.
  4. *PostgreSQL + TimescaleDB:* Cơ sở dữ liệu quan hệ chuẩn mực có extension tối ưu cho dữ liệu chuỗi thời gian (Hypertables).
- **Quyết định:** Chọn **DuckDB** kết hợp **PostgreSQL** (hoặc TimescaleDB).
- **Đánh đổi & Giá trị:** Giữ cho stack khởi điểm cực kỳ tinh gọn, tập trung sâu vào kỹ năng viết SQL phân tích và data modeling chuẩn.

---

### ADR-003: Giới hạn phạm vi MVP vào 1 cặp giao dịch duy nhất (`BTCUSDT` Spot)
- **Bối cảnh:** Dễ bị sa đà vào việc cố gắng ingest hàng trăm cặp giao dịch cùng lúc khiến pipeline quá tải và khó gỡ lỗi khi mới bắt đầu.
- **Quyết định:** Chỉ chọn **Binance Spot `BTCUSDT`**.
- **Đánh đổi & Giá trị:**
  - `BTCUSDT` có thanh khoản và tần suất khớp lệnh cao nhất thị trường, đảm bảo dữ liệu streaming đổ về liên tục để kiểm thử hệ thống.
  - Tối giản hóa logic để tập trung giải quyết triệt để bài toán khó nhất: **Order Book L2 Sequence Verification & Resync**. Khi kiến trúc đã chuẩn, mở rộng sang N symbols chỉ là việc thêm cấu hình.

---

### ADR-004: Bảo toàn dữ liệu gốc ở tầng Bronze (Raw Append-Only Parquet)
- **Bối cảnh:** Khi stream dữ liệu về, có nên chỉ lưu bảng sạch (Silver) để tiết kiệm dung lượng ổ cứng?
- **Quyết định:** Bắt buộc lưu toàn bộ raw JSON payload nguyên bản vào tầng Bronze dưới dạng các tệp `parquet` hoặc `ndjson` phân vùng theo ngày/giờ.
- **Đánh đổi & Giá trị:**
  - *Nhược điểm:* Tốn thêm dung lượng lưu trữ cục bộ (khoảng vài trăm MB mỗi ngày).
  - *Ưu điểm vượt trội:* Đây là nguyên lý sống còn của Data Engineering: **Khả năng kiểm toán (Auditability) và Tái tạo (Replayability)**. Nếu công thức tính nến hoặc logic làm sạch ở tầng Silver có lỗi, ta có thể replay lại toàn bộ dữ liệu lịch sử từ Bronze mà không bao giờ mất dữ liệu gốc.

---

### ADR-005: Mô hình triển khai 100% Docker Compose cục bộ
- **Bối cảnh:** Cân nhắc giữa việc dựng ngay hạ tầng trên AWS/GCP (EC2, MSK, S3, Snowflake) hay chạy cục bộ.
- **Quyết định:** Triển khai **100% trên Docker Compose cục bộ** cho giai đoạn showcase MVP.
- **Đánh đổi & Giá trị:**
  - Không tốn chi phí thẻ tín dụng/Cloud hàng tháng của người học.
  - Bất kỳ ai tải repository về (bao gồm cả nhà tuyển dụng) đều có thể chạy thử nghiệm ngay lập tức trên máy của họ chỉ bằng 1 câu lệnh mà không cần cấu hình tài khoản đám mây phức tạp.
  - Sẵn sàng đóng gói Cloud sau khi MVP hoàn tất (sẽ chuyển Docker Compose sang AWS ECS/EKS hoặc tương đương ở Phase mở rộng).

---

## 2. Nhật ký cập nhật quyết định (Changelog)

| Ngày | Quyết định | Người đưa ra | Trạng thái |
|---|---|---|---|
| 2026-11-17 | Khởi tạo tài liệu dự án, chuyển hướng sang CV showcase | Chủ dự án | Đã chốt |
| 2026-11-22 | Chốt Stack khởi điểm: Docker Compose, Redpanda, Python Asyncio, DuckDB | Chủ dự án & AI Agent | Đã chốt |
| 2026-11-22 | Chốt phạm vi MVP: 1 cặp `BTCUSDT` Binance Spot | Chủ dự án & AI Agent | Đã chốt |
| 2026-11-22 | Cập nhật cấu trúc tài liệu sang chuẩn kỹ thuật kèm Mermaid Diagrams | Chủ dự án & AI Agent | Hoàn thành |
