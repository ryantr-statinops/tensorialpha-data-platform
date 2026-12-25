# Chaos Testing & Debugging Runbook (MT5-first)

Tài liệu mô tả các kịch bản **Chaos Engineering** để kiểm chứng tính bền bỉ (Resilience) và toàn vẹn dữ liệu (Data Integrity) của pipeline MT5. Các kịch bản 1–4 của era Binance (WS reconnect, L2 resync) đã được thay thế bằng các kịch bản tương ứng với kiến trúc poll/RPC hiện tại.

---

## 1. Restart `mt5-terminal` giữa phiên (polling recovery)

- **Mục tiêu:** Kiểm chứng connector tự phục hồi khi terminal Wine biến mất.
- **Cách thực hiện:** `docker compose restart mt5-terminal` (hoặc `docker compose stop mt5-terminal` 30 giây rồi `start`).
- **Kỳ vọng:**
  - `mt5-connector` log `mt5_tick_poll_failed`/`mt5_bar_poll_failed` với `error_type=Mt5ConnectionError`; counter `mt5_poll_errors_total` tăng.
  - Connector **không crash** (`restart: unless-stopped` chỉ là lưới an toàn); khi terminal healthy trở lại, poller tiếp tục từ cursor cũ, không丢 tick trong khoảng terminal sống (tick trong lúc chết chỉ mất nếu terminal không lưu lịch sử).
  - Dedupe theo `(time_msc, bid, ask)` chống phát lại tick ở cursor khi fetch window chồng lấn.

## 2. Bơm payload lỗi vào Redpanda

- **Mục tiêu:** Kiểm chứng Pydantic v2 contract chặn dữ liệu bẩn.
- **Cách thực hiện:** Publish 1 JSON message có `"bid": "-1"` hoặc thiếu `time_msc` vào topic `market.xauusd.ticks` (qua `rpk` hoặc `kafka-cat` từ container Redpanda).
- **Kỳ vọng:**
  - `processor` không crash; envelope bị drop trước khi ghi Bronze/Timescale.
  - Log có cấu trúc `mt5_event_dropped` kèm `reason=ValidationError`; counter `events_dropped_total` (service `processor`, symbol `MT5`) tăng 1.

## 3. Replay Bronze Parquet 2 lần liên tiếp

- **Mục tiêu:** Kiểm chứng idempotency Silver/Gold (`duplicate_rate == 0%`).
- **Cách thực hiện:** Đọc các file `.parquet` trong `data/bronze/` (partition `stream=tick`/`bar`) và đẩy lại qua `Mt5EventProcessor.process_envelope` 2 lần liên tiếp (tương tự `tests/integration/test_storage_idempotency.py`).
- **Kỳ vọng:**
  - `SELECT COUNT(*) - COUNT(DISTINCT (broker, symbol, time_msc)) FROM tick_silver;` trả về `0`.
  - `candle_gold` không nhân đôi dòng; bar đóng lại chỉ update các cột OHLC/volume tại chỗ.

## 4. Ngắt kết nối WebSocket Delta tại Distribution Gateway

- **Mục tiêu:** Kiểm chứng gateway dọn subscriber chết và phục vụ lại ngay.
- **Cách thực hiện:** Mở client WS tới `ws://127.0.0.1:8080/ws/stream?streams=ticks,bars` (hoặc qua frontend proxy `ws://127.0.0.1:3000/ws/stream`), sau đó kill client hoặc restart container `distribution`.
- **Kỳ vọng:**
  - `GET /api/v1/status` trả `status: "ok"` (hoặc `degraded` khi DB thật sự mất); `/health` luôn `200`.
  - Broadcaster gỡ websocket chết trong lần broadcast kế tiếp (`delivered < subscribers`), không crash tiến trình.
  - Client kết nối lại nhận tiếp delta `ticks`/`bars` bình thường.

## 5. Chạy lại Compaction và Backfill nhiều lần

- **Mục tiêu:** Kiểm chứng idempotency của batch job và khả năng vá gap lớn hơn `chunk_limit` (mặc định 1000).
- **Cách thực hiện:**
  - Xóa thử vài dòng bar trong `candle_gold`, rồi chạy:
    ```bash
    uv run marketstream-jobs backfill-mt5 \
      --symbol XAUUSD --stream bars --timeframe M5 \
      --start 2026-12-20T00:00:00+00:00 \
      --end 2026-12-21T00:00:00+00:00
    ```
  - Chạy `uv run marketstream-jobs compact --date 2026-12-20 --bronze-dir data/bronze` hai lần liên tiếp.
- **Kỳ vọng:**
  - Lần backfill đầu trả `repaired > 0`; chạy lại cùng khoảng trả `repaired == 0`.
  - Gap > 1000 bar được chia thành nhiều chunk request, không bỏ sót.
  - Hai lần compact cho cùng nội dung file output (atomic rename), dedupe theo `event_id`, output tách nhóm theo `source/broker/symbol/stream`.

## 6. Terminal chưa đăng nhập / sai server

- **Mục tiêu:** Kiểm chứng hành vi thất bại rõ ràng khi MT5 chưa login.
- **Cách thực hiện:** Khởi stack với `.env` trống `MT5_LOGIN`, không đăng nhập qua noVNC.
- **Kỳ vọng:**
  - `mt5-connector` retry vô hạn với log `initialize failed`; `mt5_poll_errors_total` tăng dần.
  - Sau khi đăng nhập thủ công qua http://127.0.0.1:6081 và tick đầu tiên xuất hiện, connector tự bắt đầu emit — không cần restart service.
