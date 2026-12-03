# ADR-0006: Kiến trúc Thin-Server / Smart-Client Distribution & Tách biệt Batch Orchestration

- **Trạng thái:** Đã chốt (2026-12-04)

## Bối cảnh
Trong MVP (Sprints 1–5), `dashboard/app.py` (Streamlit) chạy trên server và liên tục query trực tiếp `TimescaleDB` để dựng lại bảng giá, nến 1m và ảnh chụp Order Book L2. Khi mở rộng cho nhiều client hoặc phục vụ Quant Research, việc bắt server gánh toàn bộ truy vấn lịch sử, tính toán chỉ báo kỹ thuật và render state cho từng client sẽ làm tăng tải CPU/RAM và phá vỡ giới hạn `< 3 GB` RAM của stack cục bộ.

Đồng thời, khi phát sinh các tác vụ batch (gộp Bronze Parquet, đối soát/backfill REST, chạy backtest nhiều tham số), cần một ranh giới rõ ràng để không trộn lẫn vào luồng streaming 24/7 (`ingestion` → `Redpanda` → `processor`).

## Các phương án xem xét
1. **Fat Server (REST API + Server-side Aggregation/Rendering truyền thống):** Client chỉ nhận JSON đã tính sẵn; dễ làm nhưng server tốn tài nguyên query DB và tính toán lặp lại cho mỗi client.
2. **Thin Server / Smart Client + Tách Batch Plane:**
   - **Server Streaming Core:** Chỉ giữ trách nhiệm bắt buộc phải tập trung (ingest WebSocket/REST, validate Pydantic v2, đảm bảo sequence, lưu Bronze Parquet & Silver/Gold TimescaleDB).
   - **Thin Distribution Gateway (Sprint 6):** Chỉ broadcast **WebSocket delta stream** (`trades`, `depth-diffs`) và phục vụ **Bronze Parquet** dạng file cột (HTTP Range / static download) để client (Browser/DuckDB-WASM hoặc Python Polars/DuckDB) tự dựng state Order Book, tự gộp nến, tự tính indicator và tự query lịch sử cục bộ.
   - **Batch / Orchestration Plane (`jobs/`):** Các tác vụ định kỳ hoặc tính toán nặng (`compact`, `backfill`) được tách thành hàm Python thuần, idempotent để có thể chạy độc lập hoặc điều phối bởi **Flowforge** (hoặc orchestrator nhẹ khác) mà không chạm vào luồng streaming.

## Quyết định
Chọn **Phương án 2 (Thin Server / Smart Client + Tách Batch Plane)**.

## Đánh đổi & Giá trị
- Giảm mạnh tải CPU, RAM và truy vấn TimescaleDB trên server; dễ scale số lượng client đọc dữ liệu.
- Client chịu trách nhiệm dựng view state và tính toán nhẹ (indicator, chart aggregation) trên dữ liệu delta/Parquet nhận được.
- Tách bạch `src/marketstream/jobs/` giúp dễ tích hợp **Flowforge** cho các bài toán Finance/Quant batch về sau mà không làm phức tạp lõi streaming.
