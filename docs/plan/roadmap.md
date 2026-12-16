# Lộ trình & Kế hoạch học tập cùng AI Agent

Tài liệu này vạch ra lộ trình 5 Sprint triển khai **MarketStream** từ số 0 đến một Showcase hoàn chỉnh (cộng thêm Sprint 6 mở rộng sau MVP), cùng phương pháp tương tác để người học **làm chủ hoàn toàn kiến thức Data Engineering** khi đồng hành cùng AI Agent.

---

## 1. Phương pháp học 1-on-1 với AI Agent: 4 Bước làm chủ kiến thức

Để tránh bẫy *"AI viết hết code, người học không hiểu gì"*, mỗi tính năng trong từng Sprint bắt buộc tuân theo chu trình 4 bước:

```text
[BƯỚC 1: Concept & Trade-offs] ──> [BƯỚC 2: Blueprint & Contract] ──> [BƯỚC 3: Implementation & Review] ──> [BƯỚC 4: Chaos & Debug Test]
```

1. **Bước 1: Nắm chắc Concept & So sánh Trade-off trước khi code** — Giải thích bản chất công nghệ, cơ chế tầng thấp, và lý do chọn giải pháp.
2. **Bước 2: Thống nhất Blueprint & Data Contract** — Thống nhất cấu trúc module, interface hàm, schema Pydantic v2 và error handling trước khi code.
3. **Bước 3: AI Co-pilot & Bạn là Code Owner** — Triển khai từng commit nhỏ kèm giải thích và unit test.
4. **Bước 4: Chaos Testing (Phá vỡ hệ thống để học Debug)** — Mô phỏng ngắt mạng, payload lỗi, ép sequence gap để kiểm chứng khả năng tự phục hồi.

---

## 2. Sơ đồ lộ trình 5 Sprint MVP + Post-MVP

```mermaid
flowchart TD
    S1["Sprint 1: Ingestion Engine & WS Resilience\n(Asyncio, Backoff/Jitter, Structlog, Prometheus)"] --> S2["Sprint 2: Redpanda Broker & Data Contracts\n(3 Topics, aiokafka, Pydantic v2, DLQ)"]
    S2 --> S3["Sprint 3: Stateful Engine & Order Book L2\n(Top 1000 Bids/Asks, Sequence Check, Resync)"]
    S3 --> S4["Sprint 4: Medallion Storage Layer\n(Local Parquet Bronze, TimescaleDB Silver/Gold)"]
    S4 --> S5["Sprint 5: Observability & UI Showcase\n(Grafana, Streamlit, README Showcase)"]
    S5 -.-> S6["Sprint 6 (Post-MVP): Thin-Server Distribution & Batch Jobs\n(WS Delta, Parquet Range API, Flowforge-ready Jobs)"]
```

---

## 3. Tổng hợp các Sprint

| Sprint | Chủ đề | Trạng thái | Tài liệu chi tiết |
|---|---|---|---|
| **Sprint 1** | Môi trường Docker, Logging & WebSocket Ingestion Resilience | ✅ Hoàn thành | [sprint-01-ingestion.md](sprints/sprint-01-ingestion.md) |
| **Sprint 2** | Redpanda Message Broker (`aiokafka`) & Pydantic v2 Data Contracts | ✅ Hoàn thành | [sprint-02-redpanda-contracts.md](sprints/sprint-02-redpanda-contracts.md) |
| **Sprint 3** | Stateful Stream Processing & Thuật toán Order Book L2 | ✅ Hoàn thành | [sprint-03-orderbook-l2.md](sprints/sprint-03-orderbook-l2.md) |
| **Sprint 4** | Lưu trữ Medallion (Local Parquet Bronze + TimescaleDB Silver/Gold) | ✅ Hoàn thành | [sprint-04-medallion-storage.md](sprints/sprint-04-medallion-storage.md) |
| **Sprint 5** | Prometheus + Grafana, Streamlit UI & Portfolio Polish | ✅ Hoàn thành | [sprint-05-observability-ui.md](sprints/sprint-05-observability-ui.md) |
| **Sprint 6 (Post-MVP)** | Thin-Server Distribution (WS Delta + Parquet Range) & Batch Jobs sẵn sàng cho Flowforge | ✅ Hoàn thành | [sprint-06-distribution.md](sprints/sprint-06-distribution.md) |
