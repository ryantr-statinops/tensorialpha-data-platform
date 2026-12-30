# Specifications (`docs/specs/`)

Tài liệu đặc tả kỹ thuật của **TensoriAlpha Platform** — mô tả phạm vi, kiến trúc hệ thống, mô hình dữ liệu, các hợp đồng (contracts) và API.

## Đặc tả hiện hành (MT5-first, Phase 1–9)

| Tài liệu | Nội dung chính |
|---|---|
| [05 · MT5 BFF REST & WebSocket API](05-mt5-bff-api.md) | BFF REST API (`/api/v1/symbols`, `/bars`, `/ticks/latest`, `/status`), WebSocket delta stream và Parquet serving. |
| [06 · Kiến trúc hệ thống MT5](06-mt5-system-architecture.md) | Nguyên tắc thiết kế (local-first, replay-first, idempotent, loopback-only), sơ đồ component, sequence bootstrap/poll tick/poll bar, port topology và failure modes. |
| [07 · Mô hình dữ liệu & Contracts MT5](07-mt5-data-model.md) | Medallion MT5, data contracts `TickContract`/`BarContract`/`SymbolSpec`, envelope chuẩn, ERD + DDL `tick_silver`/`candle_gold`, idempotency semantics, quy ước UTC hai lớp (broker wall-clock → UTC). |

Vận hành thực tế hằng ngày: [`docs/dev/mt5-local-runbook.md`](../dev/mt5-local-runbook.md) · Quy ước vận hành ngắn gọn: [`docs/dev/data-contracts.md`](../dev/data-contracts.md) · Hồ sơ quyết định kiến trúc: [ADR-0007](../plan/adr/0007-mt5-first-data-source.md).

## Hồ sơ lịch sử — MVP Binance Spot (Sprints 1–6)

> [!IMPORTANT]
> Bốn tài liệu dưới đây mô tả MVP `BTCUSDT` Binance Spot và **đã bị thay thế** bởi pivot MT5-first (Phases 1–9): pipeline Binance (ingestion WS/REST, L2 Order Book, Streamlit) được xóa hoàn toàn ở Phase 9. Nội dung được giữ nguyên làm hồ sơ lịch sử của giai đoạn nền tảng; khi đọc, đối chiếu với [06](06-mt5-system-architecture.md) và [07](07-mt5-data-model.md) để thấy gì còn đúng trong kiến trúc hiện hành.

| Tài liệu | Nội dung chính | Điểm đã bị thay thế |
|---|---|---|
| [01 · Project Overview](01-project-overview.md) | Bối cảnh bài toán, mục tiêu kép, phạm vi In-Scope / Out-of-Scope, tiêu chí thành công. | Nguồn dữ liệu & mục tiêu sử dụng (crypto showcase → MT5/XAUUSD cho TensoriAlpha) |
| [02 · Scope & Requirements](02-scope-and-requirements.md) | Phạm vi MVP, yêu cầu chức năng, phi chức năng, SLA/SLO. | Luồng dữ liệu (WS push → poll), symbol đơn lẻ → đa symbol |
| [03 · System Architecture](03-system-architecture.md) | Kiến trúc Docker Compose, WebSocket State Machine, thuật toán Order Book L2 & Resync. | Toàn bộ — thay bởi [06](06-mt5-system-architecture.md) |
| [04 · Data Model & Contracts](04-data-model-and-contracts.md) | Kiến trúc Medallion, ERD, Pydantic v2 Contracts (`trade_silver`, `ohlcv_candle_gold`). | Bảng & contracts Binance — thay bởi [07](07-mt5-data-model.md) |
