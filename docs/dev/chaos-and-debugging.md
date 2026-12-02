# Chaos Testing & Debugging Runbook

Tài liệu này mô tả 4 kịch bản **Chaos Engineering** bắt buộc để kiểm chứng tính bền bỉ (Resilience) và toàn vẹn dữ liệu (Data Integrity) của MarketStream.

---

## 1. Ngắt mạng WebSocket 30 giây (Sprint 1)
- **Mục tiêu:** Kiểm chứng Exponential Backoff + Random Jitter và tự phục hồi.
- **Cách thực hiện:** Tắt mạng hoặc ngắt kết nối container `ingestion` trong 30 giây (`docker network disconnect ...` rồi `connect`).
- **Kỳ vọng:**
  - Log JSON từ `structlog` ghi nhận `websocket_disconnected`, `retry_attempt` tăng dần cùng `backoff_seconds`.
  - Prometheus counter `websocket_reconnects_total` tăng lên.
  - Khi có mạng lại, kết nối tự khôi phục không cần restart container.

## 2. Bơm payload lỗi vào Redpanda (Sprint 2)
- **Mục tiêu:** Kiểm chứng Pydantic v2 Data Contract chặn dữ liệu bẩn.
- **Cách thực hiện:** Gửi 1 JSON message có `"p": "-100.0"` hoặc thiếu trường `"t"` vào topic `market.btcusdt.trades`.
- **Kỳ vọng:**
  - `processor` không bị crash.
  - ValidationError được log có cấu trúc, counter `events_dropped_total` tăng 1.

## 3. Ép Sequence Gap trên Order Book L2 (Sprint 3)
- **Mục tiêu:** Kiểm chứng khả năng phát hiện mất gói tin và tự động Resync.
- **Cách thực hiện:** Bỏ qua 1 depth diff event trong test hoặc giả lập `U > previous_u + 1`.
- **Kỳ vọng:**
  - `L2Engine` chuyển trạng thái sang `DESYNCHRONIZED`, xóa state cũ.
  - Counter `orderbook_sequence_gaps_total` tăng 1.
  - Hệ thống tự gọi `GET /api/v3/depth?symbol=BTCUSDT&limit=1000`, đối soát lại buffer và chuyển về `SYNCHRONIZED` dưới 3 giây.

## 4. Replay Bronze Parquet 2 lần liên tiếp (Sprint 4)
- **Mục tiêu:** Kiểm chứng tính Idempotent (`duplicate_rate == 0%`).
- **Cách thực hiện:** Chạy script replay đọc các file `.parquet` trong `data/bronze/` đẩy lại vào TimescaleDB 2 lần liên tiếp.
- **Kỳ vọng:**
  - `SELECT COUNT(*) - COUNT(DISTINCT (symbol, trade_id, trade_time_utc)) FROM trade_silver;` trả về `0`.
