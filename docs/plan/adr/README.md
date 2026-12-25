# Architecture Decision Records (`docs/plan/adr/`)

Bộ hồ sơ ghi lại các **Quyết định Kiến trúc (ADR)** cùng bối cảnh, phương án xem xét và đánh đổi cho dự án **MarketStream**.

| ADR | Quyết định | Trạng thái |
|---|---|---|
| [ADR-0001](0001-redpanda-over-kafka.md) | Chọn **Redpanda** (Single-Node + `aiokafka`) thay vì Apache Kafka JVM / Redis Streams | Đã chốt |
| [ADR-0002](0002-timescaledb-over-duckdb.md) | Chọn **PostgreSQL + TimescaleDB** cho Silver/Gold thay vì DuckDB / ClickHouse | Đã chốt |
| [ADR-0003](0003-btcusdt-mvp-scope.md) | Giới hạn phạm vi MVP vào 1 cặp **`BTCUSDT` Spot** | **Đã bị thay thế** bởi [ADR-0007](0007-mt5-first-data-source.md) |
| [ADR-0004](0004-bronze-local-parquet.md) | Lưu trữ tầng Bronze bằng **Local Parquet** append-only thay vì MinIO/S3 | Đã chốt |
| [ADR-0005](0005-local-docker-compose.md) | Triển khai 100% **Docker Compose cục bộ** (kèm Prometheus + Grafana + Streamlit) | Đã chốt *(Streamlit đã được bỏ ở Phase 9)* |
| [ADR-0006](0006-thin-server-smart-client.md) | Kiến trúc **Thin-Server / Smart-Client Distribution** & tách biệt Batch Orchestration | Đã chốt |
| [ADR-0007](0007-mt5-first-data-source.md) | **Chuyển hướng MT5-first**: MetaTrader 5 (Wine local) làm nguồn dữ liệu đầu tiên, poll tick/bar thay WebSocket, bỏ L2 Order Book | Đã chốt |

## Nhật ký cập nhật quyết định (Changelog)

| Ngày | Quyết định | Người đưa ra | Trạng thái |
|---|---|---|---|
| 2026-11-17 | Khởi tạo tài liệu dự án, chuyển hướng sang CV showcase | Chủ dự án | Đã chốt |
| 2026-11-22 | Chốt phạm vi MVP 1 cặp `BTCUSDT` & tài liệu Mermaid | Chủ dự án & AI Agent | Bị thay thế bởi ADR-0007 |
| 2026-12-02 | Chốt stack chi tiết: Redpanda (`aiokafka`), Local Parquet Bronze, TimescaleDB Silver/Gold, Prometheus + Grafana + Streamlit, Post-MVP Distribution API | Chủ dự án & AI Agent | Đã chốt *(Streamlit đã bỏ ở Phase 9)* |
| 2026-12-04 | Chốt kiến trúc Thin-Server / Smart-Client cho Distribution (Sprint 6) và tách tầng Batch Jobs sẵn sàng tích hợp Flowforge | Chủ dự án & AI Agent | Đã chốt |
| 2026-12-24 | **ADR-0007 — Pivot MT5-first**: terminal Wine local + RPC `mt5linux`, poller tick/bar, BFF cho frontend repo riêng; xóa pipeline Binance sau 9 phase | Chủ dự án & AI Agent | Đã chốt |
