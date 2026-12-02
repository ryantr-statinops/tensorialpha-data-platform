# ADR-0001: Lựa chọn Redpanda + `aiokafka` thay vì Apache Kafka JVM hoặc Redis Streams

- **Trạng thái:** Đã chốt (2026-12-02)

## Bối cảnh
Cần một Durable Message Buffer để tách rời tầng Ingestion khỏi tầng Processing, có khả năng replay tin nhắn và hỗ trợ Consumer Groups chuẩn công nghiệp.

## Các phương án xem xét
1. **Apache Kafka chuẩn (JVM/KRaft):** Chuẩn mực công nghiệp nhưng ngốn RAM (1–1.5GB cho JVM), khởi động chậm trên máy local khi chạy cùng TimescaleDB + Prometheus + Grafana.
2. **Redis Streams:** Rất nhẹ, nhưng API và cơ chế Consumer Group khác chuẩn Kafka, giảm giá trị học tập phỏng vấn DE.
3. **Redpanda (Single-Node Docker):** Viết bằng C++, tương thích 100% giao thức Kafka API, không cần JVM/Zookeeper, khởi động dưới 1 giây, tốn ~400MB RAM.

## Quyết định
Chọn **Redpanda (Single-Node Docker)** với 3 topics tách biệt (`market.btcusdt.trades`, `market.btcusdt.klines`, `market.btcusdt.depth-diffs`) và client Python **`aiokafka`** (native `asyncio`).

## Đánh đổi & Giá trị
- Học và viết code hoàn toàn theo chuẩn Kafka ecosystem nhưng tổng RAM hệ thống vẫn giữ được dưới 3GB.
- `aiokafka` tích hợp tự nhiên với `asyncio` event loop của Ingestion và Processing service.
