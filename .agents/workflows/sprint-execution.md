# Sprint Execution Workflow (4-Step Learning Loop)

Mỗi tính năng trong các Sprint 1–5 được triển khai theo 4 bước:

1. **Step 1 — Concept & Trade-offs:** Giải thích bản chất kỹ thuật và lý do chọn giải pháp trước khi viết code.
2. **Step 2 — Blueprint & Contract:** Chốt interface hàm, Pydantic v2 schema, và error cases.
3. **Step 3 — Implementation & Unit Tests:** Viết code sạch trong `src/marketstream/` kèm unit test trong `tests/unit/`, chạy `ruff`, `black`, `pytest`.
4. **Step 4 — Chaos & Debug Test:** Chạy kịch bản phá vỡ theo `docs/dev/chaos-and-debugging.md` và xác minh metrics trên Prometheus/Grafana.
