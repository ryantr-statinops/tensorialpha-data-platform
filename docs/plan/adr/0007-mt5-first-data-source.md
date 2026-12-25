# ADR-0007: Chuyển hướng sang MT5-first — MetaTrader 5 làm nguồn dữ liệu đầu tiên

- **Trạng thái:** Đã chốt (2026-12-24)
- **Thay thế:** [ADR-0003](0003-btcusdt-mvp-scope.md) (giới hạn MVP vào `BTCUSDT` Binance Spot)

## Bối cảnh

Sau khi hoàn thành MVP Binance Spot (Sprints 1–6), dự án cần một nguồn dữ liệu phục vụ mục tiêu thực tế của hệ sinh thái TensoriAlpha: dữ liệu **XAUUSD/FX đa symbol từ broker MetaTrader 5** thay vì một cặp crypto đơn lẻ. Yêu cầu mới:

- Chạy hoàn toàn **trên máy Linux local** — không phụ thuộc cloud, không công khai ra internet.
- MT5 không có bản Linux native chính thức; cách chạy chuẩn là **Wine** (bản "Linux support" của MetaQuotes vẫn là installer Windows).
- Frontend tách repo riêng, chỉ cần **một cổng duy nhất** hướng ra host.

Bài toán kỹ thuật cũng đổi tính chất: thay vì WebSocket push + tái tạo Order Book L2, MT5 cung cấp **tick/bar lịch sử qua API polling** (`copy_ticks_from`, `copy_rates_from`) — trạng thái sổ lệnh nội bộ của L2 không tồn tại trong mô hình này.

## Quyết định

1. **MetaTrader 5 là nguồn dữ liệu đầu tiên** của MarketStream, chạy trong container `mt5-terminal` (Wine + bridge RPC `mt5linux`, upstream image `lprett/mt5linux`), thao tác đăng nhập broker qua noVNC chỉ trên loopback.
2. Kiến trúc ingest đổi từ **push (WebSocket)** sang **pull (poller có cursor + dedupe)**: `Mt5TickPoller` (dedupe theo `(time_msc, bid, ask)`), `Mt5BarPoller` (chỉ phát bar đã đóng).
3. Giữ nguyên trục kiến trúc đã chứng minh: Redpanda (topic `market.{symbol}.ticks|bars`), Pydantic v2 contracts, Medallion Bronze Parquet → TimescaleDB (`tick_silver`, `candle_gold`), BFF FastAPI cho frontend.
4. Replay/CI không cần Wine: `ReplayMt5Client` (JSONL fixtures) + test E2E replay cho toàn pipeline.
5. Tiến hành theo **9 phase nhỏ**, mỗi phase một PR; Phase 9 dọn sạch pipeline Binance (ingestion WS/REST, L2 order book, Streamlit dashboard, contracts `events.py`).
6. Timestamp 2 lớp: MT5 trả **wall-clock của broker**; `mt5_mapper` re-tag theo `broker_timezone` rồi quy đổi UTC trước khi tạo contract.

## Phương án xem xét

| Phương án | Lý do không chọn |
|---|---|
| Dùng MetaTrader5 Python package trực tiếp | Chỉ chạy trên Windows; máy local là Linux |
| VPS Windows cho terminal | Trái yêu cầu local-first, tốn phí, phức tạp bảo trì |
| Các sàn crypto khác (Bybit, OKX) | Không phục vụ mục tiêu XAUUSD/FX của TensoriAlpha |
| mt5linux library-managed container (`autostart`) | Library tự tạo/xóa container, khó gắn volume Wine prefix bền vững và healthcheck theo vòng đời stack Compose |

## Đánh đổi & Giá trị

- **Polling thay WebSocket:** đơn giản, tận dụng lịch sử có sẵn của terminal; chấp nhận độ trễ cỡ `tick_poll_interval_sec` (mặc định 0.5s) — chấp nhận được cho use-case thị trường FX/Gold.
- **Wine trong container:** nặng (~1GB image) nhưng cô lập hoàn toàn prefix, có volume bền vững `mt5_wine_prefix`, không phá môi trường host.
- **Bỏ Order Book L2:** mô hình dữ liệu MT5 không có depth stream; tính năng này thuộc về era Binance và được xóa sạch ở Phase 9.
- **RPC `mt5linux` chỉ nội bộ Docker network** (không publish ra host): connector và jobs backfill gọi qua service name; noVNC là cổng host duy nhất của terminal, loopback-only.
