# ADR-0004: Bảo toàn dữ liệu gốc tầng Bronze bằng Local Parquet Append-Only

- **Trạng thái:** Đã chốt (2026-12-02)

## Bối cảnh
Khi stream dữ liệu về, cần quyết định có lưu nguyên bản raw payload không và lưu bằng Local Parquet (volume) hay dựng thêm container MinIO (S3-compatible).

## Quyết định
Bắt buộc lưu toàn bộ raw JSON payload nguyên bản vào tầng Bronze dưới dạng các tệp **Local `.parquet`** (Snappy compression) phân vùng theo giờ (`data/bronze/year=YYYY/month=MM/day=DD/hour=HH/*.parquet`), chưa dựng container MinIO ở giai đoạn MVP.

## Đánh đổi & Giá trị
- **Khả năng kiểm toán (Auditability) và Tái tạo (Replayability):** Nếu logic ở tầng Silver/Gold có lỗi, có thể replay lại toàn bộ dữ liệu lịch sử từ Bronze Parquet mà không mất dữ liệu gốc.
- **Tiết kiệm tài nguyên:** Không tốn thêm container & RAM cho MinIO ở local; khi lên Cloud sau này chỉ cần đổi storage adapter sang S3/R2.
