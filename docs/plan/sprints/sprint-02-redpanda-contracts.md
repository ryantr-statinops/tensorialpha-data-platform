# Sprint 2 · Redpanda Message Broker & Data Contracts

- **Mục tiêu kỹ thuật:** Tích hợp Redpanda vào luồng Ingestion qua `aiokafka` đẩy raw event vào 3 topics (`market.btcusdt.trades`, `market.btcusdt.klines`, `market.btcusdt.depth-diffs`); xây dựng Data Contract với Pydantic v2 để chặn dữ liệu lỗi.
- **Kiến thức DE cốt lõi:**
  - Distributed Message Log: Topic, Partition, Offset, Consumer Group.
  - Delivery semantics: `at-most-once`, `at-least-once`, `exactly-once`.
  - Data Contract với Pydantic v2 (`Decimal`, `pattern`, `ConfigDict`, timestamp/range validation) và Dead-Letter-Queue (DLQ).
- **Thử nghiệm Chaos Engineering:**
  - Gửi thử thông điệp chứa giá âm hoặc chuỗi sai định dạng → Kiểm tra Pydantic bắt lỗi, tăng `events_dropped_total` và đẩy vào DLQ/log lỗi mà không làm crash consumer.
