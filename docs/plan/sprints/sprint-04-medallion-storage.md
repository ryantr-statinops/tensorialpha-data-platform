# Sprint 4 · Medallion Storage (Local Parquet + TimescaleDB)

- **Mục tiêu kỹ thuật:** Triển khai Bronze layer lưu raw events ra Local Parquet phân vùng theo giờ (`year=/month=/day=/hour=`); tạo schema/hypertables trong TimescaleDB cho Silver (`trade_silver`) và Gold (`ohlcv_candle_gold`, `order_book_snapshot_gold`) với cơ chế Idempotent Upsert.
- **Kiến thức DE cốt lõi:**
  - Kiến trúc Medallion (Bronze immutable, Silver curated, Gold aggregated).
  - Columnar Storage với Apache Parquet + Snappy compression.
  - Tài chính chính xác: `DECIMAL` / `NUMERIC(18, 8)` thay cho `FLOAT`.
  - Idempotent writes (`ON CONFLICT DO NOTHING / DO UPDATE`) và Replay từ Bronze Parquet.
- **Thử nghiệm Chaos Engineering:**
  - Chạy lại pipeline nạp dữ liệu (replay) từ Bronze Parquet cho cùng một khoảng thời gian 2 lần liên tiếp → Kiểm tra số lượng bản ghi trong `trade_silver` và `ohlcv_candle_gold` không tăng gấp đôi (`duplicate_rate == 0%`).
