# ADR-0002: Lựa chọn PostgreSQL + TimescaleDB cho Silver/Gold thay vì DuckDB hoặc ClickHouse

- **Trạng thái:** Đã chốt (2026-12-02)

## Bối cảnh
Cần lưu trữ các bảng Silver (`trade_silver`) và Gold (`ohlcv_candle_gold`, `order_book_snapshot_gold`) để `processor` ghi/upsert liên tục, đồng thời `streamlit` và `grafana` truy vấn realtime cùng lúc.

## Các phương án xem xét
1. **DuckDB (Embedded):** Tốc độ OLAP rất nhanh và không cần container riêng, nhưng áp dụng *single-writer file lock* — không phù hợp khi `processor` ghi liên tục trong lúc `streamlit` và `grafana` mở file đọc đồng thời.
2. **ClickHouse Cluster:** Rất mạnh cho big data, nhưng quá nặng cho máy cá nhân và không hỗ trợ `UPSERT` truyền thống gọn bằng PostgreSQL cho bài toán nến chưa đóng (`is_closed=False`).
3. **PostgreSQL + TimescaleDB:** Mô hình Client–Server qua cổng `5432`, cho phép nhiều container đọc/ghi đồng thời không lo khóa file; có sẵn Hypertables và `time_bucket()`.

## Quyết định
Chọn **PostgreSQL + TimescaleDB** chạy trong container riêng cho tầng Silver và Gold.

## Đánh đổi & Giá trị
- Tốn thêm ~200–400MB RAM cho container TimescaleDB, đổi lại hỗ trợ đa kết nối đồng thời (`processor`, `streamlit`, `grafana`), `ON CONFLICT` idempotent upsert chuẩn xác và SQL chuẩn phỏng vấn DE.
