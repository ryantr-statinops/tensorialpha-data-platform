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

Ba contract Pydantic v2 dưới đây là cửa chất lượng duy nhất của pipeline — mọi envelope phải validate trước khi ghi Bronze/Silver/Gold. Nguồn chân lý: [`src/marketstream/contracts/mt5.py`](../../src/marketstream/contracts/mt5.py).

### 2.1. `TickContract` — báo giá bid/ask

| Field | Kiểu | Ràng buộc | Ghi chú |
|---|---|---|---|
| `broker` | `str` | ≥ 1 ký tự, normalize `.strip().lower()` | Nhãn broker để tách dữ liệu multi-broker |
| `symbol` | `str` | pattern `[A-Za-z0-9][A-Za-z0-9.\-#_]*`, normalize upper | VD: `XAUUSD`, `EURUSD` |
| `time_msc` | `int` | `> 0` | **Epoch ms UTC** — đã qua `mt5_mapper` từ broker wall-clock (mục 5) |
| `bid` / `ask` | `Decimal` | `>= 0`; model validator `ask >= bid` | Không bao giờ `float` |
| `last` | `Decimal` | `>= 0`, default `0` | Giá giao dịch cuối (nếu broker có) |
| `volume` | `Decimal` | `>= 0`, default `0` | Khối lượng tại tick |
| `flags` | `int` | `>= 0`, default `0` | Bit flags của MT5 (`TICK_FLAG_BID/ASK/LAST/VOLUME`) |
| `received_at_utc` | `datetime` | bắt buộc timezone-aware, convert về UTC | Thời điểm MarketStream nhận |

Derived properties: `event_time_utc` (từ `time_msc`), `spread = ask − bid`. Normalized Silver thêm `mid = (bid+ask)/2`.

### 2.2. `BarContract` — nến OHLC

| Field | Kiểu | Ràng buộc | Ghi chú |
|---|---|---|---|
| `broker`, `symbol` | `str` | như TickContract | — |
| `timeframe` | `Timeframe` enum | `M1…MN1` (21 giá trị), normalize upper | Xem `contracts.mt5.Timeframe` |
| `open_time_ms` / `close_time_ms` | `int` | `> 0`; validator `close_time_ms > open_time_ms` | UTC epoch ms; close do mapper suy ra theo timeframe |
| `open_price` / `high_price` / `low_price` / `close_price` | `Decimal` | `> 0` | Validator OHLC: `high >= max(open, close)`, `low <= min(open, close)`, `high >= low` |
| `tick_volume` | `int` | `>= 0` | Số tick trong bar |
| `real_volume` | `Decimal` | `>= 0`, default `0` | Khối lượng thực từ sàn |
| `spread` | `int` | `>= 0`, default `0` | Spread trung bình trong bar (point) |
| `is_closed` | `bool` | default `True` | Poller chỉ phát bar đã đóng |
| `received_at_utc` | `datetime` | timezone-aware → UTC | — |

Derived: `open_time_utc`, `close_time_utc`, `price_range`. Mapper tự tính `close_time_ms` cho cả **MN1** (cuối tháng, không cố định giây).

### 2.3. `SymbolSpec` — đặc tả hợp đồng instrument

| Field | Kiểu | Ràng buộc |
|---|---|---|
| `broker`, `description` | `str` | broker normalize lower |
| `symbol` | `str` | như trên |
| `digits` | `int` | `0..10` |
| `point`, `tick_size` | `Decimal` | `> 0` |
| `tick_value` | `Decimal` | `>= 0`, default `0` |
| `contract_size` | `Decimal` | `> 0` |
| `volume_min` / `volume_max` / `volume_step` | `Decimal` | `> 0`; validator `volume_max >= volume_min`, `volume_step <= volume_max` |
| `currency_profit` / `currency_margin` | `str` | ≤ 8 ký tự, normalize upper (VD `USD`) |

`SymbolSpec` dùng cho symbol discovery/validate khi connector khởi động (`ingestion/mt5_symbols.py`): symbol cấu hình mà broker không có → lỗi rõ ràng ngay lúc start, không đợi đến lúc dữ liệu trống.

### 2.4. Cửa validate & phân loại luồng

- `validate_mt5_event(envelope)` đọc `stream_type`/`type`/`event_type` (nếu có) để chọn tick/bar; không có thì **suy luận** từ field: có `timeframe`+`open_price` → bar, có `bid`+`ask` → tick; không suy ra được → lỗi.
- Alias chấp nhận: tick ← `tick|ticks|quote|quotes`; bar ← `bar|bars|candle|candles|ohlc`. Canonical sau validate: `tick` / `bar` (`mt5_stream_type_for_contract`).

## 3. Envelope chuẩn & ERD

*(Điền ở commit B3)*

## 4. Idempotency semantics

*(Điền ở commit B4)*

## 5. Quy ước UTC hai lớp

*(Điền ở commit B4)*
