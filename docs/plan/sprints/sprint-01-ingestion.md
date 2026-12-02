# Sprint 1 · Ingestion Engine & WebSocket Resilience

- **Mục tiêu kỹ thuật:** Thiết lập structured logging (`structlog` JSON), Prometheus `/metrics` endpoint, và xây dựng Ingestion Worker kết nối Binance Spot WebSocket (`BTCUSDT`) có cơ chế tự phục hồi khi rớt mạng + REST bootstrap client.
- **Kiến thức DE cốt lõi:**
  - Lập trình bất đồng bộ (Asynchronous I/O) với Python `asyncio`.
  - Giao thức WebSocket: Handshake HTTP 101, Frame, Ping/Pong Heartbeat.
  - Thuật toán Exponential Backoff + Random Jitter chống thắt cổ chai khi reconnect.
  - Structured Logging dạng JSON (`structlog`) và Prometheus metrics cơ bản.
- **Thử nghiệm Chaos Engineering:**
  - Cố tình tắt Wi-Fi hoặc ngắt mạng trong 30 giây → Quan sát worker ghi nhận log retry, tăng dần thời gian chờ, tăng counter `websocket_reconnects_total` và tự phục hồi khi có mạng trở lại.
