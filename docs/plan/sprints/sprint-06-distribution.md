# Sprint 6 · Thin-Server Distribution Gateway & Batch Jobs Readiness

- **Mục tiêu kỹ thuật:**
  1. Xây dựng tầng **Thin-Server Distribution** (`src/marketstream/distribution/`) theo ADR-0006:
     - WebSocket Delta Gateway phát trực tiếp `trades` và `depth-diffs` từ Redpanda tới client.
     - Parquet Listing & Range-Serving API (`/parquet/files`, `/parquet/download`) để client tự load dữ liệu lịch sử (DuckDB-WASM / Polars) thay vì bắt server query TimescaleDB cho mọi thao tác.
  2. Xây dựng tầng **Idempotent Batch Jobs** (`src/marketstream/jobs/`) sẵn sàng cho Data Orchestration (**Flowforge**):
     - `compact_bronze_day`: Gộp các file Bronze `.parquet` theo giờ thành file chuẩn theo ngày.
     - `backfill_missing_klines`: Quét gap nến 1m trong TimescaleDB và gọi Binance REST `/api/v3/klines` để vá idempotent.
- **Kiến thức DE cốt lõi:**
  - Kiến trúc Thin-Server / Smart-Client & Edge Offloading trong hệ thống dữ liệu tài chính.
  - HTTP Range Requests cho file columnar (Parquet) và bài toán Small File Compaction.
  - Idempotency & Reconciliation giữa Streaming Path và Batch Path (Lambda/Kappa hybrid).
- **Đầu ra hoàn thành Sprint 6:**
  - Service `distribution` chạy độc lập trong Docker Compose, vượt qua unit tests cho WS broadcaster và Parquet serving API.
  - Các hàm trong `marketstream.jobs` có unit test đầy đủ và không phụ thuộc vào engine orchestrator cụ thể.

## Trạng thái triển khai: ✅ Hoàn thành

- [x] WebSocket Delta Gateway (`distribution/ws_gateway.py`) + unit tests fan-out/stream filtering/cleanup.
- [x] Parquet Listing & HTTP Range API (`distribution/parquet_api.py`) + unit tests + chặn path traversal.
- [x] Docker Compose service `distribution` kèm healthcheck và cấu hình host/port qua biến môi trường.
- [x] `compact_bronze_day` và `backfill_missing_klines` idempotent; backfill chia chunk 1000 nến và xử lý gap thưa.
- [x] CLI `marketstream-jobs` cho `compact` và `backfill` + unit tests.
- [x] Integration smoke test cho gateway (`tests/integration/test_distribution_gateway.py`).
- [x] Runbook Chaos Testing mục 5–6 và tài liệu kiến trúc/README đồng bộ.
