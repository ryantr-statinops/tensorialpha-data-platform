# 01 · Tổng quan dự án

## 1. Tóm tắt

**MarketStream** là nền tảng thu thập, lưu trữ, xử lý dòng (stream processing) và phân tích dữ liệu thị trường tiền điện tử thời gian thực từ sàn giao dịch Binance. Dự án tập trung giải quyết bài toán xử lý dữ liệu tần suất cao cho cặp giao dịch **`BTCUSDT`**, bao gồm:
- Dữ liệu giao dịch khớp lệnh tức thời (**Trades**).
- Dữ liệu nến biến động giá (**OHLCV Kline 1m**).
- Dữ liệu sổ lệnh độ sâu cấp 2 (**L2 Order Book Bids & Asks**).

Dự án được triển khai hoàn toàn trên môi trường **Docker Compose cục bộ**, áp dụng kiến trúc chuẩn của ngành kỹ thuật dữ liệu hiện đại (**Medallion Architecture: Bronze - Silver - Gold**).

---

## 2. Vấn đề cần giải quyết trong Data Engineering

Dữ liệu tài chính thời gian thực từ các sàn giao dịch mang đầy đủ các đặc trưng thách thức nhất của lĩnh vực Kỹ thuật Dữ liệu:

1. **Lưu lượng lớn và liên tục (High Throughput & Velocity):** Hàng trăm đến hàng nghìn sự kiện mỗi giây cần được tiếp nhận mà không làm nghẽn bộ nhớ hoặc rớt gói tin.
2. **Mạng không ổn định & Mất kết nối (Network Unreliability):** Kết nối WebSocket có thể bị ngắt bất kỳ lúc nào. Hệ thống phải tự phục hồi (reconnect), bù đắp dữ liệu bị khuyết trong lúc offline (reconciliation) và phát hiện các khoảng trống chuỗi (sequence gaps).
3. **Dữ liệu đến trễ và lộn xộn (Out-of-order & Late Data):** Thời gian phát sinh sự kiện tại sàn (Event Time) khác với thời gian hệ thống nhận được (Ingest Time). Cần cơ chế Watermarking và Deduplication chuẩn xác.
4. **Trạng thái biến động phức tạp (Stateful Order Book Reconstruction):** Luồng dữ liệu Depth chỉ gửi các biến động thay đổi (diffs). Hệ thống phải duy trì một State Machine trong bộ nhớ, kết hợp giữa REST Snapshot ban đầu và luồng sự kiện WebSocket liên tục để phản ánh đúng thực tế sổ lệnh.

---

## 3. Mục tiêu kép của dự án

### Mục tiêu 1: Portfolio Showcase đẳng cấp (Career-Ready)
- Chứng minh khả năng xây dựng Data Pipeline hoàn chỉnh, sẵn sàng sản xuất (Production-grade mindset).
- Có kiến trúc phân lớp sạch sẽ, tài liệu chuẩn quốc tế, kiểm thử tự động và đo lường quan sát (Observability).
- Tạo ra dashboard trực quan sống động thể hiện luồng dữ liệu đang chạy thực tế cùng các chỉ số đo lường độ trễ (freshness, lag).

### Mục tiêu 2: Học tập toàn diện kỹ năng Data Engineering (Deep Learning)
- Không đi đường tắt: hiểu bản chất từ giao thức mạng, distributed message broker, serialization, in-memory state cho đến tối ưu hóa truy vấn SQL trên Storage Engine.
- Rèn luyện kỹ năng phân tích đánh đổi (Trade-off Analysis) và kỹ năng chẩn đoán lỗi hệ thống (Troubleshooting/Debugging).

---

## 4. Bảng phân định phạm vi (In-Scope vs Out-of-Scope)

> [!IMPORTANT]
> MarketStream là dự án **Kỹ thuật Dữ liệu (Data Engineering)**, hoàn toàn không phải dự án Khoa học Dữ liệu (Data Science) hay Đầu tư Tài chính.

| Thuộc phạm vi dự án (In-Scope) | Nằm ngoài phạm vi (Out-of-Scope) |
|---|---|
| Thu thập WebSocket & REST Streaming | Xây dựng Bot giao dịch tự động (Trading Bot) |
| Message Buffering chuẩn Kafka API (Redpanda) | Đặt lệnh mua/bán hoặc kết nối ví/tài khoản cá nhân |
| Tái tạo trạng thái Order Book L2 chính xác | Xây dựng mô hình AI/ML dự báo biến động giá |
| Kiến trúc Medallion (Bronze / Silver / Gold) | Tối ưu hóa độ trễ cấp độ Micro-giây (HFT / C++ low-level) |
| Xử lý Reconnect, Gap Resync, Idempotent | Đảm bảo SLA tài chính cấp độ ngân hàng (Tier-1 Enterprise) |
| Đo lường Observability (Freshness, Lag, Dropped) | Bao phủ hàng trăm sàn giao dịch cùng lúc |

---

## 5. Các tiêu chí thành công (Success Metrics)

Dự án được đánh giá là thành công khi đạt được các chỉ số kỹ thuật sau:

1. **End-to-End Automation:** Khởi chạy toàn bộ hệ sinh thái (Broker, Ingestion, Processor, Database, Dashboard) chỉ bằng một câu lệnh:
   ```bash
   docker compose up -d
   ```
2. **Resilience & Fault Recovery:**
   - Khi bị ngắt kết nối mạng giả lập 30 giây, Ingestion Worker tự động reconnect với Exponential Backoff.
   - Sau khi kết nối lại, hệ thống tự động tải Snapshot mới nhất từ REST API và resync lại Order Book mà không bị sai lệch số liệu.
3. **Data Integrity & Idempotency:**
   - Dữ liệu ở tầng Silver và Gold không bao giờ bị nhân đôi (Zero duplicate records) dù pipeline có bị replay hay chạy lại cùng một khoảng thời gian.
   - Giá và khối lượng giao dịch được bảo toàn độ chính xác số học (dùng Decimal/chuỗi, không bị lỗi làm tròn nhị phân của Float).
4. **Data Observability:**
   - Có dashboard thể hiện rõ độ trễ dữ liệu (Data Freshness = `Current Time - Event Time`) duy trì ở mức dưới **1 giây** trong điều kiện mạng bình thường.
