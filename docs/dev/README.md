# Developer Guide (`docs/dev/`)

Tài liệu hướng dẫn dành cho lập trình viên và AI Agent khi phát triển, kiểm thử và vận hành **TensoriAlpha Platform (`tensorialpha-platform`)**.

| Tài liệu | Nội dung chính |
|---|---|
| [setup-and-docker.md](setup-and-docker.md) | Cài đặt môi trường Python (`uv`), chạy test/lint cục bộ và khởi chạy Docker Compose MT5-first (cổng nội bộ, debug override loopback, profile frontend). |
| [data-contracts.md](data-contracts.md) | Quy ước topic `market.{symbol}.ticks|bars`, envelope chuẩn, chuẩn Pydantic v2, `Decimal` precision, UTC 2 lớp (broker wall-clock → UTC) và TimescaleDB Upsert. |
| [chaos-and-debugging.md](chaos-and-debugging.md) | Runbook Chaos Engineering MT5: restart terminal, payload lỗi, replay Bronze, WS delta, backfill/compact idempotent, terminal chưa đăng nhập. |
| [mt5-local-runbook.md](mt5-local-runbook.md) | Vận hành stack MT5-first local: `mt5-terminal` Wine/noVNC, kiểm tra end-to-end, backfill/compact và khắc phục sự cố. |
