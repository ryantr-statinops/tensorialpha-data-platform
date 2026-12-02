# ADR-0005: Mô hình triển khai 100% Docker Compose cục bộ (kèm Prometheus + Grafana)

- **Trạng thái:** Đã chốt (2026-12-02)

## Bối cảnh
Cân nhắc giữa việc dựng ngay hạ tầng trên Cloud (AWS/GCP) hay chạy cục bộ, và lựa chọn công cụ Observability.

## Quyết định
Triển khai **100% trên Docker Compose cục bộ** cho giai đoạn showcase MVP, tích hợp sẵn **Prometheus + Grafana** (giám sát kỹ thuật: lag, freshness, reconnects, sequence gaps) và **Streamlit** (trực quan hóa thị trường: trades, candles, L2 order book).

## Đánh đổi & Giá trị
- Không tốn chi phí Cloud hàng tháng; bất kỳ ai tải repo về đều chạy thử ngay được bằng `docker compose up -d`.
- Đạt chuẩn Observability thực tế nhờ Prometheus `/metrics` + Grafana provisioning ngay từ local.
- Lớp Data Distribution (FastAPI / Python SDK) được tách sang Sprint 6 (Post-MVP) để giữ MVP tập trung và đúng tiến độ.
