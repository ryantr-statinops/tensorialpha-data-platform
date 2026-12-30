# TensoriAlpha Platform Documentation Hub

Chào mừng đến với tài liệu kỹ thuật của **TensoriAlpha Platform (`tensorialpha-platform`)** — nền tảng thu thập, xử lý dòng và lưu trữ Medallion cho dữ liệu thị trường **MetaTrader 5** (tick & OHLC bar đa symbol) chạy hoàn toàn trên máy Linux local, trong hệ sinh thái **TensoriAlpha**.

> **Vận hành hiện hành:** nguồn dữ liệu đầu tiên là terminal **MT5 trong container Wine** (`mt5-terminal`), dữ liệu qua Redpanda vào TimescaleDB và phục vụ frontend qua BFF. Era MVP Binance Spot (`BTCUSDT`) đã kết thúc — xem [ADR-0007](plan/adr/0007-mt5-first-data-source.md) và ghi chú lịch sử trong từng nhánh tài liệu.

| Nhánh tài liệu | Mục lục | Trọng tâm |
|---|---|---|
| **Specifications (`specs/`)** | [specs/README.md](specs/README.md) | Đặc tả hiện hành: **05 · MT5 BFF API**, **06 · Kiến trúc hệ thống MT5**, **07 · Mô hình dữ liệu & Contracts MT5**. (01–04 là hồ sơ lịch sử của era Binance.) |
| **Developer Guide (`dev/`)** | [dev/README.md](dev/README.md) | Setup local/Docker MT5-first, Data Contracts MT5, runbook Chaos Testing, và **MT5 Local Runbook** (Wine/noVNC, backfill, troubleshooting). |
| **Execution Plan (`plan/`)** | [plan/README.md](plan/README.md) | Lộ trình 6 Sprint MVP (lịch sử) + **9 Phase pivot MT5** (hoàn thành), phương pháp 4 bước và 7 ADR (0007 = quyết định pivot). |
