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

## 5. Ngắt kết nối WebSocket Delta tới Distribution Gateway (Sprint 6)
- **Mục tiêu:** Kiểm chứng gateway dọn dẹp subscriber chết và phục vụ lại được ngay sau khi client kết nối lại.
- **Cách thực hiện:** Mở một client WebSocket tới `ws://localhost:8080/ws/stream?streams=trades,depth-diffs`, sau đó đóng client hoặc restart container `distribution` giữa chừng.
- **Kỳ vọng:**
  - `GET http://localhost:8080/health` trả về `{"status": "ok"}` và Docker healthcheck chuyển sang `healthy`.
  - Broadcaster gỡ bỏ websocket lỗi trong lần broadcast kế tiếp, không làm crash tiến trình.
  - Client mới kết nối lại nhận được delta `trades`/`depth-diffs` bình thường.

## 6. Chạy lại Compaction và Backfill nhiều lần (Sprint 6)
- **Mục tiêu:** Kiểm chứng tính idempotent của các batch job và khả năng vá gap lớn hơn 1000 nến.
- **Cách thực hiện:**
  - Xóa thử vài dòng nến 1m trong `ohlcv_candle_gold`, sau đó chạy:
    ```bash
    uv run marketstream-jobs backfill \
      --symbol BTCUSDT \
      --start 2026-12-20T00:00:00+00:00 \
      --end 2026-12-20T02:00:00+00:00
    ```
  - Chạy `uv run marketstream-jobs compact --date 2026-12-20 --bronze-dir data/bronze` hai lần liên tiếp.
- **Kỳ vọng:**
  - Lần backfill đầu trả về `repaired > 0`; chạy lại cùng khoảng trả về `repaired == 0`.
  - Gap > 1000 phút được chia thành nhiều request REST (tối đa 1000 nến/request), không bỏ sót nến.
  - Hai lần compact tạo cùng một file output, số dòng deduplicate theo `event_id` không đổi.
