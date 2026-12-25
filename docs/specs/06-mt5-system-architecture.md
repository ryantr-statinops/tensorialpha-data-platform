# 06 · Kiến trúc hệ thống MT5-first

> **Trạng thái:** Đặc tả hiện hành · Phiên bản pivot MT5 (Phase 1–9) · Thay thế [03-system-architecture.md](03-system-architecture.md) (hồ sơ lịch sử era Binance)

## Mục lục

1. [Nguyên tắc thiết kế](#1-nguyên-tắc-thiết-kế)
2. [Sơ đồ component](#2-sơ-đồ-component) *(A2)*
3. [Sequence diagrams](#3-sequence-diagrams) *(A3)*
4. [Port topology](#4-port-topology) *(A4)*
5. [Failure modes & phục hồi](#5-failure-modes--phục-hồi) *(A4)*

---

## 1. Nguyên tắc thiết kế

Bốn nguyên tắc định hình mọi quyết định kiến trúc của MarketStream thời MT5-first:

| Nguyên tắc | Ý nghĩa thực thi |
|---|---|
| **Local-first** | Toàn bộ stack chạy trên một máy Linux qua Docker Compose. Không phụ thuộc cloud; chỉ duy nhất reverse-proxy frontend (và noVNC khi cần login) hướng ra host — và luôn bind `127.0.0.1`. |
| **Replay-first** | Mọi event được lưu **raw** ở Bronze Parquet append-only trước khi biến đổi. Sự cố Silver/Gold luôn có thể vá bằng replay Bronze (xem `tests/integration/test_storage_idempotency.py`). |
| **Idempotent-by-default** | Tick upsert `DO NOTHING` theo khóa tự nhiên; bar upsert `DO UPDATE`; jobs (compact/backfill) chạy nhiều lần cho kết quả giống nhau. Poisy luận chi tiết: [07 · Data Model](07-mt5-data-model.md). |
| **Loopback-only** | RPC terminal, Redpanda, TimescaleDB, metrics, BFF đều **chỉ** nằm trong Docker network nội bộ (`expose`, không `ports`). Debug qua override riêng bind `127.0.0.1`. |

Các quyết định cụ thể (Wine terminal, poller thay WebSocket, bỏ L2 Order Book) được ghi hồ sơ tại [ADR-0007](../plan/adr/0007-mt5-first-data-source.md).

---

## 2. Sơ đồ component

*(Điền ở commit A2)*

## 3. Sequence diagrams

*(Điền ở commit A3)*

## 4. Port topology

*(Điền ở commit A4)*

## 5. Failure modes & phục hồi

*(Điền ở commit A4)*
