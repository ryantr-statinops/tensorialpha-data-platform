# Specifications (`docs/specs/`)

Tài liệu đặc tả kỹ thuật của **MarketStream** — mô tả phạm vi, kiến trúc hệ thống, mô hình dữ liệu và các hợp đồng (contracts).

| Tài liệu | Nội dung chính |
|---|---|
| [01 · Project Overview](01-project-overview.md) | Bối cảnh bài toán, mục tiêu kép, phạm vi In-Scope / Out-of-Scope, tiêu chí thành công. |
| [02 · Scope & Requirements](02-scope-and-requirements.md) | Phạm vi MVP (`BTCUSDT` Binance Spot), yêu cầu chức năng, phi chức năng, SLA/SLO. |
| [03 · System Architecture](03-system-architecture.md) | Kiến trúc Docker Compose, WebSocket State Machine, thuật toán Order Book L2 & Resync. |
| [04 · Data Model & Contracts](04-data-model-and-contracts.md) | Kiến trúc Medallion (Bronze Parquet, Silver/Gold TimescaleDB), ERD, Pydantic v2 Contracts. |
| [05 · MT5 BFF REST & WebSocket API](05-mt5-bff-api.md) | BFF REST API (`/api/v1/symbols`, `/bars`, `/ticks/latest`, `/status`), WebSocket delta stream và Parquet serving. |
