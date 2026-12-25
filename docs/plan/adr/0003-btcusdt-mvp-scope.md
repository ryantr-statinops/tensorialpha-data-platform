# ADR-0003: Giới hạn phạm vi MVP vào 1 cặp giao dịch duy nhất (`BTCUSDT` Spot)

- **Trạng thái:** **Đã bị thay thế** (2026-11-22 chốt · 2026-12-24 thay thế bởi [ADR-0007](0007-mt5-first-data-source.md))

## Bối cảnh
Dễ bị sa đà vào việc ingest hàng trăm cặp giao dịch cùng lúc khiến pipeline quá tải và khó gỡ lỗi khi mới bắt đầu.

## Quyết định
Chỉ chọn **Binance Spot `BTCUSDT`** cho toàn bộ giai đoạn MVP.

## Đánh đổi & Giá trị
- `BTCUSDT` có thanh khoản và tần suất khớp lệnh cao nhất thị trường, đảm bảo dữ liệu streaming đổ về liên tục để kiểm thử hệ thống.
- Tối giản hóa logic để tập trung giải quyết triệt để bài toán khó nhất: **Order Book L2 Sequence Verification & Resync**. Khi kiến trúc đã chuẩn, mở rộng sang nhiều symbol chỉ là việc thêm cấu hình.
