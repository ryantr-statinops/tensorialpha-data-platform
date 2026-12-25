# Developer Guide (`docs/dev/`)

Tài liệu hướng dẫn dành cho lập trình viên và AI Agent khi phát triển, kiểm thử và vận hành **MarketStream**.

| Tài liệu | Nội dung chính |
|---|---|
| [setup-and-docker.md](setup-and-docker.md) | Cài đặt môi trường Python (`uv`), chạy test/lint cục bộ và khởi chạy Docker Compose. |
| [data-contracts.md](data-contracts.md) | Quy ước 3 Redpanda topics, chuẩn Pydantic v2, `Decimal` precision và TimescaleDB Upsert. |
| [chaos-and-debugging.md](chaos-and-debugging.md) | Runbook thực hành Chaos Engineering (ngắt mạng, payload lỗi, sequence gap, replay Bronze, Distribution Gateway & Batch Jobs). |
| [mt5-local-runbook.md](mt5-local-runbook.md) | Vận hành stack MT5-first local: `mt5-terminal` Wine/noVNC, kiểm tra end-to-end, backfill/compact và khắc phục sự cố. |
