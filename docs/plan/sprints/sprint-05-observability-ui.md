# Sprint 5 · Observability, Streamlit UI & Portfolio Showcase

- **Mục tiêu kỹ thuật:** Cấu hình Prometheus + Grafana provisioning dashboards (Freshness, Lag, Throughput, Reconnects, Sequence Gaps); xây dựng Streamlit Dashboard trực quan hóa sổ lệnh L2, nến 1m từ TimescaleDB; hoàn thiện `README.md` chính của repository.
- **Kiến thức DE cốt lõi:**
  - 5 trụ cột của Data Observability: Freshness, Volume, Schema, Distribution, Lineage.
  - Kỹ thuật đo Processing Lag và End-to-End Data Freshness.
  - Đóng gói sản phẩm: `Makefile`, Docker Compose healthcheck, chạy 1-click.
- **Đầu ra hoàn thành dự án:**
  - Toàn bộ stack khởi chạy mượt mà bằng `docker compose up -d` trong ngưỡng `< 3 GB` RAM.
  - Repository GitHub sạch sẽ, commit rõ ràng theo từng wave, tài liệu kiến trúc hoàn chỉnh.
