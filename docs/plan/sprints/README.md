# Sprints (`docs/plan/sprints/`)

> **Ghi chú lịch sử:** 6 Sprint dưới đây mô tả MVP Binance Spot (`BTCUSDT`) — giai đoạn học tập nền tảng của dự án. Từ Phase 1 (PR #1) dự án đã pivot sang **MT5-first**; pipeline Binance (ingestion WS/REST, L2 Order Book, Streamlit dashboard) được xóa hoàn toàn ở Phase 9 (PR #9). Nội dung mỗi sprint giữ nguyên làm hồ sơ; xem [ADR-0007](../adr/0007-mt5-first-data-source.md) và [roadmap](../roadmap.md) cho kiến trúc hiện hành.

1. [Sprint 1 · Ingestion Engine & WS Resilience](sprint-01-ingestion.md)
2. [Sprint 2 · Redpanda Broker & Data Contracts](sprint-02-redpanda-contracts.md)
3. [Sprint 3 · Stateful Engine & Order Book L2](sprint-03-orderbook-l2.md)
4. [Sprint 4 · Medallion Storage (Parquet + TimescaleDB)](sprint-04-medallion-storage.md)
5. [Sprint 5 · Observability, Streamlit UI & Polish](sprint-05-observability-ui.md)
6. [Sprint 6 · Thin-Server Distribution Gateway & Batch Jobs](sprint-06-distribution.md) ✅
