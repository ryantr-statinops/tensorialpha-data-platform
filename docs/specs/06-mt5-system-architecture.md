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

Bốn nguyên tắc định hình mọi quyết định kiến trúc của TensoriAlpha Platform thời MT5-first:

| Nguyên tắc | Ý nghĩa thực thi |
|---|---|
| **Local-first** | Toàn bộ stack chạy trên một máy Linux qua Docker Compose. Không phụ thuộc cloud; chỉ duy nhất reverse-proxy frontend (và noVNC khi cần login) hướng ra host — và luôn bind `127.0.0.1`. |
| **Replay-first** | Mọi event được lưu **raw** ở Bronze Parquet append-only trước khi biến đổi. Sự cố Silver/Gold luôn có thể vá bằng replay Bronze (xem `tests/integration/test_storage_idempotency.py`). |
| **Idempotent-by-default** | Tick upsert `DO NOTHING` theo khóa tự nhiên; bar upsert `DO UPDATE`; jobs (compact/backfill) chạy nhiều lần cho kết quả giống nhau. Bàn luận chi tiết: [07 · Data Model](07-mt5-data-model.md). |
| **Loopback-only** | RPC terminal, Redpanda, TimescaleDB, metrics, BFF đều **chỉ** nằm trong Docker network nội bộ (`expose`, không `ports`). Debug qua override riêng bind `127.0.0.1`. |

Các quyết định cụ thể (Wine terminal, poller thay WebSocket, bỏ L2 Order Book) được ghi hồ sơ tại [ADR-0007](../plan/adr/0007-mt5-first-data-source.md).

---

## 2. Sơ đồ component

Sơ đồ dưới là **kiến trúc vật lý** trong một máy host Linux duy nhất; mọi service giao tiếp qua Docker network nội bộ mặc định của Compose (`tensorialpha-platform_default`).

```mermaid
flowchart LR
    subgraph HOST["Máy host Linux (local)"]
        subgraph TERMINAL["mt5-terminal (Wine container)"]
            MT5EXE["terminal64.exe\n(MetaTrader 5)"]
            RPC["mt5server.exe\n(mt5linux RPyC bridge)\n:18812"]
            NOVNC["noVNC UI\n:8080 (host 127.0.0.1:6081)"]
        end

        subgraph CONNECTOR["mt5-connector"]
            TICKPOLL["Mt5TickPoller\n(cursor + dedupe)"]
            BARPOLL["Mt5BarPoller\n(chỉ bar đã đóng)"]
            PUB["Mt5EnvelopePublisher"]
        end

        RP[("Redpanda\nmarket.{symbol}.ticks|bars")]

        subgraph PROC["processor"]
            GATE["Mt5EventProcessor\n(validate_mt5_event)"]
            NORM["normalize_mt5_tick|bar"]
        end

        BRONZE[("Bronze Parquet\nsource/broker/symbol/stream/…\nappend-only")]
        TSDB[("TimescaleDB\ntick_silver · candle_gold")]

        subgraph BFFSVC["distribution (BFF)"]
            REST["/api/v1/symbols|bars|ticks/latest|status"]
            WSG["/ws/stream\n(DeltaBroadcaster + Mt5GatewayConsumer)"]
            PARQ["/parquet/files (Range API)"]
        end

        PROXY["frontend-proxy (nginx)\n127.0.0.1:3000"]
        PROM["Prometheus"]
        GRAF["Grafana"]
    end

    MT5EXE ---|Wine| RPC
    RPC <-->|"poll: copy_ticks_from / copy_rates_from"| TICKPOLL
    RPC <--> BARPOLL
    TICKPOLL --> PUB
    BARPOLL --> PUB
    PUB -->|"aiokafka, key=symbol"| RP
    RP --> GATE
    GATE --> NORM
    GATE -->|"envelope raw"| BRONZE
    NORM -->|"upsert idempotent"| TSDB
    RP -->|"topic market.*.ticks|bars"| WSG
    TSDB --> REST
    BRONZE --> PARQ
    PROXY -->|"/api /ws → :8080"| REST
    PROXY -->|"/ → frontend:3000"| WSG
    CONNECTOR -.->|"/metrics :8002"| PROM
    PROC -.->|"/metrics :8001"| PROM
    PROM --> GRAF
```

**Ghi chú vòng đời:**

- `mt5-terminal` là image upstream [`lprett/mt5linux`](https://github.com/lucas-campagna/mt5linux) + wrapper entrypoint của TensoriAlpha; Wine prefix bền vững qua volume `mt5_wine_prefix` (giữ trạng thái đăng nhập qua restart).
- `mt5-connector` **chờ** `mt5-terminal` đạt `service_healthy` (healthcheck TCP tới `:18812`) mới khởi động, và `restart: unless-stopped` để tự thử lại trong lúc chưa đăng nhập broker.
- Trình duyệt **chỉ** nói chuyện với `frontend-proxy` (profile `frontend`); mọi service khác không publish cổng ra host trong compose mặc định.

## 3. Sequence diagrams

### 3.1. Bootstrap lần đầu (đăng nhập broker)

```mermaid
sequenceDiagram
    autonumber
    participant D as Docker Compose
    participant T as mt5-terminal (Wine)
    participant U as Người dùng (noVNC)
    participant C as mt5-connector
    participant RP as Redpanda

    D->>T: up -d (healthcheck TCP :18812)
    activate T
    T-->>D: unhealthy (RPC chưa sẵn sàng)
    Note over T: Xvfb + x11vnc + mt5server.exe khởi động
    T-->>D: healthy
    D->>C: start (đã chờ condition: service_healthy)
    activate C
    C->>T: mt5.initialize(host=mt5-terminal, port=18812)
    T-->>C: thất bại (terminal chưa đăng nhập broker)
    Note over C: retry vô hạn · log "initialize failed" ·<br/>counter mt5_poll_errors_total{error_type=Mt5ConnectionError}
    U->>T: http://127.0.0.1:6081 → File → Login to Trade Account
    Note over T: volume mt5_wine_prefix giữ đăng nhập qua restart
    C->>T: mt5.initialize(...) — thử lại thành công
    T-->>C: OK (terminal_info trả về)
    C->>T: copy_ticks_from / copy_rates_from (mỗi poll_interval_sec)
    T-->>C: raw ticks / bars
    C->>RP: publish envelope market.{symbol}.ticks|bars
    deactivate C
    deactivate T
```

**Autologin (tùy chọn):** đặt `MT5_LOGIN`/`MT5_PASSWORD`/`MT5_SERVER` trong `.env` để terminal tự đăng nhập khi khởi động; nếu trống, bước 8–9 là đăng nhập thủ công bắt buộc trước khi connector nhận được dữ liệu.

### 3.2. Vòng poll tick

```mermaid
sequenceDiagram
    autonumber
    participant T as mt5-terminal (RPC)
    participant P as Mt5TickPoller
    participant M as mt5_mapper
    participant PUB as Mt5EnvelopePublisher
    participant RP as Redpanda

    loop mỗi tick_poll_interval_sec (mặc định 0.5s)
        P->>P: cursor = last time_msc đã phát (UTC)
        P->>T: fetch_ticks(symbol, start=cursor_broker_wall, count=batch_size)
        T-->>P: list[RawTick] (sắp xếp theo time_msc)
        loop mỗi RawTick
            P->>P: dedupe (time_msc, bid, ask) tại cursor
            P->>M: map_tick(raw, broker_timezone)
            M-->>P: TickContract (UTC, Decimal)
            P->>P: emit nếu mới · counter mt5_ticks_polled_total
            P->>P: mt5_last_tick_age_seconds.set(age)
            P->>PUB: on_contract(contract)
            PUB->>PUB: envelope_for_contract (event_id, ingested_at_utc…)
            PUB->>RP: send_message(topic=market.{sym}.ticks, key=symbol)
        end
    end
```

**Bất biến:** tick chỉ được phát **đúng một lần** — cursor là `time_msc` UTC cuối cùng; tick cùng millisecond dedupe theo `(bid, ask)` nên cửa sổ fetch chồng lấn không gây trùng.

### 3.3. Vòng poll bar

```mermaid
sequenceDiagram
    autonumber
    participant T as mt5-terminal (RPC)
    participant P as Mt5BarPoller
    participant M as mt5_mapper
    participant PUB as Mt5EnvelopePublisher
    participant RP as Redpanda

    loop mỗi bar_poll_interval_sec (mặc định 5s)
        loop mỗi cặp (symbol, timeframe)
            P->>T: fetch_bars(symbol, tf, start=open_time_cursor, count)
            T-->>P: list[RawBar]
            loop mỗi RawBar (theo thứ tự time)
                P->>M: map_bar(raw, tf) → close_time_ms suy ra theo tf (MN1 = cuối tháng)
                M-->>P: BarContract
                alt close_time_ms > now
                    P->>P: bỏ qua (bar chưa đóng — KHÔNG phát bar partial)
                else open_time_ms <= cursor
                    P->>P: bỏ qua (đã phát rồi)
                else
                    P->>PUB: on_contract(contract) · counter mt5_bars_polled_total
                    PUB->>RP: send_message(topic=market.{sym}.bars, key=symbol)
                    P->>P: cursor = open_time_ms
                end
            end
        end
    end
```

**Bất biến:** chỉ bar **đã đóng** mới được phát, mỗi `(symbol, timeframe, open_time_ms)` đúng một lần; bar cuối phiên bị broker điều chỉnh sẽ được vá lại ở Gold qua `DO UPDATE` khi backfill chạy lại (xem [07 · Data Model](07-mt5-data-model.md#6-idempotency-semantics)).

## 4. Port topology

Nguyên tắc: **mặc định không publish gì ra host** ngoài noVNC (cần cho đăng nhập thủ công); mọi thứ khác đi qua Docker network nội bộ. Muốn inspect từ host phải chủ ý bật override debug — và mọi mapping luôn bind `127.0.0.1`, không bao giờ `0.0.0.0`.

### 4.1. Compose mặc định (`docker compose up -d`)

| Service | Cổng | Kiểu | Ghi chú |
|---|---|---|---|
| `mt5-terminal` | `18812` (RPC) | `expose` — internal only | Connector và jobs backfill gọi qua service name |
| `mt5-terminal` | `8080` (noVNC UI) | `ports: 127.0.0.1:${MT5_NOVNC_PORT:-6081}:8080` | Cổng host duy nhất của terminal; dùng để đăng nhập MT5 lần đầu |
| `mt5-connector` | `8002` `/metrics` | internal | Prometheus scrape qua network |
| `processor` | `8001` `/metrics` | internal | Prometheus scrape qua network |
| `redpanda` | `9092` | internal | Bỏ advertise external trong topology mặc định |
| `timescaledb` | `5432` | internal | DSN chỉ dùng bên trong network |
| `prometheus` / `grafana` | `9090` / `3000` | internal | Xem qua debug override khi cần |
| `distribution` (BFF) | `8080` | internal | Chỉ frontend-proxy (hoặc debug) gọi |

### 4.2. Profile `frontend` (opt-in)

| Service | Cổng | Kiểu | Ghi chú |
|---|---|---|---|
| `frontend` | `3000` | internal | Build từ repo riêng (`FRONTEND_BUILD_CONTEXT`, mặc định `../tensorialpha-frontend`) |
| `frontend-proxy` (nginx) | `80` | `ports: 127.0.0.1:${FRONTEND_PORT:-3000}:80` | **Cổng trình duyệt duy nhất**: `/` → frontend, `/api` + `/ws` → BFF `:8080` (WebSocket upgrade headers cho `/ws`) |

### 4.3. Override debug (`-f docker-compose.debug.yml [--profile debug]`)

| Mapping loopback | Dùng để |
|---|---|
| `127.0.0.1:19092` → Redpanda | `rpk` / client Kafka debug |
| `127.0.0.1:5432` → TimescaleDB | `psql` inspect Silver/Gold |
| `127.0.0.1:9090` → Prometheus (profile `debug`) | UI Prometheus |
| `127.0.0.1:3001` → Grafana (profile `debug`) | UI Grafana (né cổng 3000 của frontend) |
| `127.0.0.1:8080` → BFF | curl API/WS khi chưa có frontend |
| `127.0.0.1:5901` → VNC thô của terminal | fallback khi noVNC lỗi |

---

## 5. Failure modes & phục hồi

Bảng tổng hợp; kịch bản thực hành chi tiết và lệnh tái hiện nằm ở [dev/chaos-and-debugging.md](../dev/chaos-and-debugging.md), thủ thuật vận hành ở [dev/mt5-local-runbook.md](../dev/mt5-local-runbook.md).

| Sự cố | Phát hiện | Hành vi hệ thống | Phục hồi |
|---|---|---|---|
| `mt5-terminal` chết / restart giữa phiên | Healthcheck `:18812` fail; connector log `Mt5ConnectionError` | Poller **không crash** — bắt `Mt5Error` mỗi cycle, đếm `mt5_poll_errors_total`, thử lại cycle sau | Terminal healthy lại → poll tiếp tục từ cursor cũ; tick trong khoảng terminal chết chỉ mất nếu chính terminal không còn lịch sử |
| Terminal sống nhưng **chưa đăng nhập** broker | `mt5.initialize` trả `False` | Connector retry vô hạn (`restart: unless-stopped` là lưới an toàn), không publish dữ liệu rác | Đăng nhập qua noVNC `127.0.0.1:6081`; volume `mt5_wine_prefix` giữ đăng nhập cho các lần sau |
| Envelope sai contract (payload bẩn) | `validate_mt5_event` raise | Processor drop **trước khi ghi**; log `mt5_event_dropped`, counter `events_dropped_total{service=processor}` | Không cần — DLQ logic; dữ liệu gốc vẫn nằm ở Bronze nếu từng được ghi qua đường khác |
| TimescaleDB mất kết nối | `/api/v1/status` → `{"status":"degraded","database":"unavailable"}`; processor log lỗi upsert | BFF vẫn trả `200` cho `/status` (giải thích rõ thay vì 5xx mù mờ); REST bar/tick trả `503` | DB về lại → processor tự upsert tiếp; lấp lỗ bằng `backfill-mt5` hoặc replay Bronze |
| WS client chết giữa stream | `send_text` raise trong `DeltaBroadcaster` | Broadcaster gỡ socket chết ngay trong batch broadcast đó, tiến trình không crash; `delivered < subscribers` | Client tự reconnect nhận tiếp delta `ticks`/`bars` |
| Trùng lặp do replay / fetch chồng lấn | — | Tick: `ON CONFLICT DO NOTHING`; bar: `DO UPDATE`; Bronze: dedupe theo `event_id` khi compact | Idempotent — chạy lại replay/backfill/compact nhiều lần cho kết quả giống nhau |

**Liên kết kiểm chứng tự động:** mỗi bất biến trên có test tương ứng — `test_mt5_ingestion.py` (dedupe/cursor), `test_storage_idempotency.py` (replay), `test_ws_gateway.py` (dead client), `test_mt5_replay_e2e.py` (toàn tuyến).
