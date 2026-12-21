# 03 · Kiến trúc hệ thống

## 1. Sơ đồ kiến trúc tổng quan (Docker Compose Environment)

Hệ thống được thiết kế theo mô hình luồng sự kiện phân tầng (**Decoupled Event-Driven Pipeline**). Tầng thu thập không phụ thuộc trực tiếp vào tầng lưu trữ mà giao tiếp hoàn toàn qua Message Broker bền vững.

```mermaid
flowchart TD
    subgraph "External World (Binance Public API)"
        WS["Binance Spot WebSocket\nwss://stream.binance.com:9443/ws\n(Trades, 1m Klines, Depth 100ms)"]
        REST["Binance Spot REST API\nhttps://api.binance.com/api/v3\n(Depth Snapshot, Historical Klines)"]
    end

    subgraph "Docker Compose Infrastructure"
        subgraph "Ingestion Service (Python Asyncio)"
            Worker["Stream Ingestion Collector\n(WebSocket Client + Heartbeat)"]
            Poller["REST Bootstrap & Reconciler\n(Snapshot Fetcher)"]
        end

        subgraph "Message Buffer (Redpanda - Kafka API)"
            RP[("Redpanda Broker\nTopics:\n- market.btcusdt.trades\n- market.btcusdt.klines\n- market.btcusdt.depth-diffs")]
        end

        subgraph "Processing Service (Stateful Stream Engine)"
            Consumer["aiokafka Consumer & Router"]
            QualityGate["Data Quality & Contract Validator\n(Pydantic v2 Check)"]
            L2Engine["Order Book L2 State Machine\n(Sorted Bids/Asks in Memory)"]
        end

        subgraph "Storage Layer (Medallion)"
            Bronze[("Bronze Layer (Local Parquet)\ndata/bronze/year=.../hour=...\nAppend-Only Raw Events")]
            Silver[("Silver Layer (TimescaleDB)\ntrade_silver\nNormalized & Deduplicated")]
            Gold[("Gold Layer (TimescaleDB)\nohlcv_candle_gold\norder_book_snapshot_gold")]
        end

        subgraph "Observability & Serving"
            Prom["Prometheus\n(Scrape /metrics)"]
            Graf["Grafana\n(Pipeline Health & Lag)"]
            UI["Streamlit Dashboard\n(Realtime Market & L2 UI)"]
        end
    end

    WS --> Worker
    REST --> Poller
    Worker -->|Publish JSON via aiokafka| RP
    Poller -->|Publish L2 snapshot| RP

    RP --> Consumer
    Consumer --> QualityGate
    QualityGate --> L2Engine

    QualityGate -->|Append immutable raw| Bronze
    QualityGate -->|Idempotent UPSERT| Silver
    L2Engine -->|Publish snapshots & spreads| Gold
    Silver -->|Aggregate / Upsert candles| Gold

    Worker -.->|/metrics| Prom
    Consumer -.->|/metrics| Prom
    L2Engine -.->|/metrics| Prom
    Prom --> Graf
    Gold --> UI
```

---

## 2. Vòng đời kết nối WebSocket (Connection Lifecycle State Machine)

```mermaid
stateDiagram-v2
    [*] --> Disconnected

    Disconnected --> Connecting: Khởi tạo kết nối WebSocket
    Connecting --> Connected: Handshake thành công (HTTP 101)
    Connecting --> Reconnecting: Kết nối thất bại (Lỗi mạng / Timeout)

    state Connected {
        [*] --> Subscribed
        Subscribed --> Listening: Gửi SUBSCRIBE payload
        Listening --> ProcessingMessage: Nhận thông điệp JSON
        ProcessingMessage --> Listening: Đẩy vào Redpanda & tiếp tục
        Listening --> Heartbeating: Mỗi 30 giây gửi Ping
        Heartbeating --> Listening: Nhận Pong hợp lệ
    }

    Connected --> Reconnecting: Mất mạng / Socket Closed / Ping Timeout
    Reconnecting --> WaitingBackoff: Tăng số lần thử (retry_count++)
    WaitingBackoff --> Connecting: Hết thời gian chờ (Backoff + Jitter)
    Reconnecting --> FatalError: Vượt quá giới hạn Retry tối đa
    FatalError --> [*]: Báo động cảnh báo & Dừng an toàn
```

---

## 3. Thuật toán tái tạo Order Book L2 & Xử lý Sequence Gap

Order Book của Binance chỉ gửi các bản ghi thay đổi (**diffs**). Để có một cuốn sổ lệnh hợp lệ, hệ thống phải tuân thủ nghiêm ngặt quy trình sau:

```mermaid
sequenceDiagram
    autonumber
    participant WS as Binance WebSocket (Depth Diff)
    participant Engine as Order Book Engine
    participant REST as Binance REST API
    participant Broker as Redpanda Topic

    Note over Engine: 1. Khởi động Engine cho BTCUSDT
    Engine->>WS: Đăng ký stream btcusdt@depth@100ms
    WS-->>Engine: Bắt đầu đẩy các Depth Events
    Note over Engine: Đưa các events vào Buffer tạm thời\n(Chưa có Snapshot thì chưa áp dụng được)

    Engine->>REST: GET /api/v3/depth?symbol=BTCUSDT&limit=1000
    REST-->>Engine: Trả về Base Snapshot (lastUpdateId = N)
    Note over Engine: Nạp Snapshot vào In-memory State (lastUpdateId = N)

    Note over Engine: 2. Đối soát Buffer tạm thời
    loop Kiểm tra từng event đệm
        alt u <= N (Final updateId nhỏ hơn snapshot)
            Engine->>Engine: Bỏ qua (Dữ liệu đã cũ)
        else U <= N + 1 VÀ u >= N + 1 (Event đầu tiên khớp)
            Engine->>Engine: Áp dụng diff vào State, cập nhật lastUpdateId = u
        end
    end

    Note over Engine: 3. Luồng Live Processing liên tục
    loop Nhận Live Event mới từ Redpanda
        Broker-->>Engine: Event mới (First Update ID: U, Final Update ID: u)
        alt U == previous_u + 1 (Chuỗi update liên tục tuyệt đối)
            Engine->>Engine: Cập nhật Bids/Asks (Xóa nếu Qty = 0, Ghi đè nếu Qty > 0)
            Engine->>Engine: Cập nhật previous_u = u
            Engine->>Engine: Trạng thái: SYNCHRONIZED
        else U > previous_u + 1 (BỊ NHẢY CÓC SEQUENCE GAP!)
            Note over Engine,WS: PHÁT HIỆN LỖI: Dữ liệu mạng bị rớt gói tin!
            Engine->>Engine: Đánh dấu trạng thái: DESYNCHRONIZED
            Engine->>Engine: Xóa sổ lệnh hiện tại và Buffer
            Engine->>REST: Kích hoạt tải lại Snapshot mới ngay lập tức
        end
    end
```

---

## 4. Chi tiết các thành phần hạ tầng

### 4.1. Ingestion Engine (Python Asyncio)
- **Công nghệ:** Python 3.11+, `websockets`, `aiohttp`, `aiokafka`, `structlog`.
- **Cơ chế Backoff:** $T_{wait} = \min(T_{max}, T_{base} \times 2^{retry}) + \text{uniform}(0, Jitter)$.
- **Non-blocking Publisher:** Sử dụng `AIOKafkaProducer` để không làm nghẽn event loop khi đẩy message vào Redpanda.

### 4.2. Durable Buffer (Redpanda)
- **Cấu hình tối ưu Local:** 1 node broker duy nhất, tương thích 100% Kafka API, không cần JVM/Zookeeper.
- **Topics & Partitioning:**
  - `market.btcusdt.trades` (1 partition)
  - `market.btcusdt.klines` (1 partition)
  - `market.btcusdt.depth-diffs` (1 partition — đảm bảo thứ tự tuyệt đối theo thời gian cho `BTCUSDT`).
  - Cấu hình retention: 24 giờ hoặc tối đa 5 GB để tránh đầy ổ cứng local.

### 4.3. Medallion Storage (Local Parquet + TimescaleDB)
- **Bronze (Local Parquet):** Ghi bằng `pyarrow`, phân vùng theo giờ (`year=/month=/day=/hour=`), nén Snappy, bất biến để phục vụ Audit và Replay.
- **Silver & Gold (PostgreSQL + TimescaleDB):** Chạy container riêng qua mạng Docker (`5432`), hỗ trợ nhiều service (`processor`, `streamlit`, `grafana`) đọc/ghi đồng thời mà không bị khóa file. Tận dụng Hypertables và `time_bucket()`.

### 4.4. Cơ chế Observability & Giám sát Pipeline
- **Log chuẩn hóa:** Toàn bộ component xuất log JSON qua `structlog`:
  ```json
  {"timestamp": "2026-12-02T15:30:00Z", "level": "INFO", "service": "orderbook-engine", "symbol": "BTCUSDT", "event": "orderbook_synced", "last_update_id": 482910482, "spread": "0.01"}
  ```
- **Metrics Prometheus cốt lõi:**
  1. `events_ingested_total` (Counter)
  2. `events_dropped_total` (Counter)
  3. `event_processing_latency_ms` (Histogram)
  4. `data_freshness_seconds` (Gauge)
  5. `orderbook_sequence_gaps_total` (Counter)
  6. `websocket_reconnects_total` (Counter)

---

## 5. Ranh giới Thin-Server Distribution & Batch Orchestration (Sprint 6+)

Để server không phải gánh phần tính toán/hiển thị mà client tự xử lý được (ADR-0006), hệ thống tách rõ 3 vùng trách nhiệm:

```mermaid
flowchart LR
    subgraph "Server Streaming Core"
        RP[("Redpanda")] --> PROC["Processor\n(L2 & Quality Gate)"]
        PROC --> BRONZE[("Bronze Parquet")]
        PROC --> TSDB[("TimescaleDB")]
    end

    subgraph "Thin Distribution Gateway"
        DIST["FastAPI Gateway\n(WS Delta + Parquet Range)"]
    end

    subgraph "Smart Client Edge"
        CLIENT["Browser / Quant SDK\n(L2 View, Indicators, DuckDB/Polars)"]
    end

    subgraph "Batch & Quant Orchestration"
        JOBS["marketstream.jobs\n(Compact, Backfill)\nReady for Flowforge"]
    end

    RP --> DIST
    BRONZE --> DIST
    DIST -->|WS Delta + Parquet| CLIENT
    BRONZE <--> JOBS
    TSDB <--> JOBS
```

1. **Server Streaming Core:** Chỉ làm nhiệm vụ bắt buộc phải tập trung (Ingest, Pydantic v2 validation, L2 sequence integrity, lưu trữ Bronze/Silver/Gold).
2. **Thin Distribution Gateway (`distribution/`):** Phát WebSocket delta (`trades`, `depth-diffs`) từ Redpanda và cấp file Bronze Parquet (HTTP Range) để client tự dựng Order Book, tự tính indicator và tự query lịch sử cục bộ.
3. **Batch & Orchestration Layer (`jobs/`):** Đóng gói các tác vụ định kỳ (`compact`, `backfill`) dưới dạng hàm Python thuần idempotent để có thể chạy độc lập hoặc điều phối qua **Flowforge**.

### 5.1. Triển khai hiện tại (Sprint 6)

- **Gateway (`marketstream.distribution.main`):** lắng nghe cấu hình qua `MARKETSTREAM_DISTRIBUTION_HOST`/`MARKETSTREAM_DISTRIBUTION_PORT`, phục vụ `/health`, `/parquet/files`, `/parquet/files/{relative_path}` (hỗ trợ HTTP Range) và `/ws/stream?streams=trades,depth-diffs`.
- **Broadcaster:** fan-out delta từ Redpanda theo `stream`, hỗ trợ subscriber `all`, tự loại bỏ websocket chết khi gửi lỗi và giải phóng subscriber khi ngắt kết nối.
- **Shutdown an toàn:** task tiêu thụ Redpanda được `cancel` và `await` có kiểm soát trước khi đóng consumer.
- **Batch jobs:** `backfill_missing_klines` gom các epoch thiếu thành từng run liên tục và chia request tối đa 1000 nến/lần (xử lý được gap > 1000 và gap thưa); `compact_bronze_day` deduplicate theo `event_id`, ghi atomic và idempotent. Cả hai chạy được qua CLI `marketstream-jobs`.
- **Vận hành:** service `distribution` có healthcheck trong Docker Compose; kịch bản kiểm chứng nằm trong `docs/dev/chaos-and-debugging.md` (mục 5–6).
