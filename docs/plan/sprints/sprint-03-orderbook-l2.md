# Sprint 3 · Stateful Stream Processing & Order Book L2

- **Mục tiêu kỹ thuật:** Xây dựng Consumer đọc từ Redpanda, cài đặt thuật toán ghép REST Snapshot với WebSocket Depth Diffs để duy trì sổ lệnh Top 1000 Bids/Asks chính xác theo thời gian thực, kèm normalizer và deduplication.
- **Kiến thức DE cốt lõi:**
  - Stateful Stream Processing trong bộ nhớ.
  - Xác minh tính liên tục của chuỗi dữ liệu (`U <= prev_u + 1` khi khởi tạo, `U == prev_u + 1` khi live).
  - Reconciliation pattern: Kết hợp Batch (REST Snapshot) và Stream (Diffs).
- **Thử nghiệm Chaos Engineering:**
  - Cố tình bỏ qua (drop) một event diff ngẫu nhiên để tạo Sequence Gap nhân tạo → Kiểm tra Engine phát hiện gap, chuyển `DESYNCHRONIZED`, tăng `orderbook_sequence_gaps_total` và tự gọi REST API kéo snapshot mới dựng lại.
