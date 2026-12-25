# 07 · Mô hình dữ liệu & Hợp đồng dữ liệu MT5

> **Trạng thái:** Đặc tả hiện hành · Phiên bản pivot MT5 (Phase 1–9) · Thay thế [04-data-model-and-contracts.md](04-data-model-and-contracts.md) (hồ sơ lịch sử era Binance)

## Mục lục

1. [Kiến trúc Medallion](#1-kiến-trúc-medallion)
2. [Data contracts](#2-data-contracts) *(B2)*
3. [Envelope chuẩn & ERD](#3-envelope-chuẩn--erd) *(B3)*
4. [Idempotency semantics](#4-idempotency-semantics) *(B4)*
5. [Quy ước UTC hai lớp](#5-quy-ước-utc-hai-lớp) *(B4)*

---

## 1. Kiến trúc Medallion

Medallion ở đây phục vụ 3 hứa hẹn: **Replay** (phát lại từ raw), **Audit** (truy vết nguồn gốc từng event), **Idempotent** (chống trùng lặp).

```mermaid
flowchart LR
    A["Envelope JSON\n(mt5-connector publish)"] -->|"append-only\nghi raw trước"| B[("BRONZE · Local Parquet\nsource/broker/symbol/stream/\nyear/month/day/hour\n(Payload nguyên bản + metadata)")]
    B -->|"validate_mt5_event\nnormalize_mt5_tick"| C[("SILVER · TimescaleDB\ntick_silver\n(UTC, DECIMAL, spread/mid)")]
    B -->|"validate_mt5_event\nnormalize_mt5_bar"| D[("GOLD · TimescaleDB\ncandle_gold\n(OHLC + tick/real volume)")]

    B -.->|"jobs compact\n(dedupe event_id)"| B2[("compacted/\nbronze_YYYYMMDD.parquet\n(gom file theo nhóm)")]
    B -.->|"replay khi cần"| C
    B -.->|"replay khi cần"| D
```

**Phân vai với tài liệu dev:** đặc tả này là **nguồn chân lý đầy đủ** (schema, khóa, ngữ nghĩa). [`dev/data-contracts.md`](../dev/data-contracts.md) là *cheat-sheet* vận hành ngắn gọn — quy ước topic, envelope, quy tắc `Decimal`/UTC, upsert — cho ai cần tra nhanh khi code.

---

## 2. Data contracts

*(Điền ở commit B2)*

## 3. Envelope chuẩn & ERD

*(Điền ở commit B3)*

## 4. Idempotency semantics

*(Điền ở commit B4)*

## 5. Quy ước UTC hai lớp

*(Điền ở commit B4)*
