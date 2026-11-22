# Kế hoạch & Tài liệu Kỹ thuật Dự án MarketStream

> **Dự án:** MarketStream — Realtime Crypto Data Engineering Platform  
> **Trạng thái:** Kế hoạch kiến trúc & Lộ trình học tập chi tiết (Đã chốt)  
> **Môi trường:** Docker Compose cục bộ (Local-first, Non-cloud native ban đầu)  
> **Cặp giao dịch mục tiêu (MVP):** `BTCUSDT` (Binance Spot)  
> **Phương pháp tiếp cận:** Học sâu Data Engineering qua thực hành từng bước cùng AI Agent

---

## 1. Giới thiệu tổng quan

**MarketStream** là dự án xây dựng một nền tảng dữ liệu thị trường (Market Data Platform) thời gian thực từ đầu đến cuối (End-to-End). Dự án được thiết kế với hai mục tiêu song hành:
1. **Showcase Portfolio đẳng cấp:** Thể hiện năng lực giải quyết các bài toán kỹ thuật dữ liệu phức tạp (Streaming Ingestion, Message Buffering, Stateful Stream Processing, Medallion Lakehouse, Data Quality & Observability).
2. **Lộ trình học tập Data Engineering thực chiến:** Nắm vững bản chất kiến trúc hệ thống phân tán, xử lý lỗi mạng, và tư duy kỹ thuật dữ liệu chuẩn chỉnh khi đồng hành cùng AI Agent.

---

## 2. Mục lục tài liệu

| STT | Tài liệu | Nội dung chính |
|:---:|---|---|
| **01** | [01 · Tổng quan dự án](01-project-overview.md) | Bối cảnh bài toán, mục tiêu kép, giá trị đầu ra, các tiêu chí thành công của dự án. |
| **02** | [02 · Phạm vi & Yêu cầu](02-scope-and-requirements.md) | Phạm vi MVP (BTCUSDT, Spot), yêu cầu chức năng, phi chức năng, SLA/SLO về dữ liệu. |
| **03** | [03 · Kiến trúc hệ thống](03-architecture.md) | Sơ đồ kiến trúc Docker Compose, Sequence Diagram dựng Order Book L2, State Machine kết nối WebSocket. |
| **04** | [04 · Mô hình dữ liệu](04-data-model.md) | Kiến trúc Medallion (Bronze/Silver/Gold), sơ đồ ERD, Data Contracts và đặc tả kiểu dữ liệu tài chính. |
| **05** | [05 · Lộ trình & Kế hoạch học tập](05-roadmap-and-learning-plan.md) | Chi tiết 5 Sprints, phương pháp học 1-on-1 với AI Agent và các bài tập Chaos Engineering. |
| **06** | [06 · Quyết định kỹ thuật & Đánh đổi](06-decisions-and-tradeoffs.md) | Bộ hồ sơ ADR (Architecture Decision Records) giải thích lý do lựa chọn công nghệ và trade-offs. |

---

## 3. Kiến trúc luồng dữ liệu tóm tắt

```mermaid
flowchart LR
    A["Binance Spot WS & REST\n(BTCUSDT)"] --> B["Asyncio Ingestion Worker\n(Reconnect & Buffer)"]
    B --> C["Redpanda Message Broker\n(Kafka-compatible Topics)"]
    C --> D["Stateful Processing Engine\n(Order Book L2 & Dedup)"]
    D --> E[("Medallion Storage\nBronze -> Silver -> Gold")]
    E --> F["Observability & Dashboard\n(Freshness, Lag & Visualizer)"]
```

---

## 4. Nguyên tắc học tập và phát triển

- **Concept First:** Không bao giờ copy-paste mã nguồn mà chưa hiểu rõ lý thuyết nền tảng và trade-off kỹ thuật.
- **Local-First & Resource Efficient:** Vận hành toàn bộ hệ sinh thái dữ liệu mượt mà trên Docker Compose cục bộ bằng Redpanda, Python Asyncio và DuckDB/PostgreSQL.
- **Chaos & Resilience:** Chủ động thử thách hệ thống bằng cách ngắt mạng, gửi dữ liệu lỗi, ép sequence ID nhảy cóc để kiểm chứng khả năng tự phục hồi (Self-healing).
