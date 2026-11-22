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
            Worker["Stream Ingestion Collector\n(Websocket Client + Heartbeat)"]
            Poller["REST Bootstrap & Reconciler\n(Snapshot Fetcher)"]
        end

        subgraph "Message Buffer (Redpanda)"
            RP[("Redpanda Broker (Kafka API)\nTopics:\n- raw.trades\n- raw.klines\n- raw.depth-diffs")]
        end

        subgraph "Processing Service (Stateful Stream Engine)"
            Consumer["Event Normalizer & Router"]
            L2Engine["Order Book L2 State Machine\n(Sorted Bids/Asks in Memory)"]
            QualityGate["Data Quality & Contract Validator\n(Pydantic Schema Check)"]
        end

        subgraph "Storage Layer (Medallion)"
            Bronze[("Bronze Layer (MinIO / Local Parquet)\nRaw Immutable Append-Only Events")]
            Silver[("Silver Layer (DuckDB / TimescaleDB)\nNormalized Trades & Clean Events")]
            Gold[("Gold Layer (DuckDB / TimescaleDB)\nOHLCV Marts & Order Book Metrics")]
        end

        subgraph "Serving & Observability"
            Prom["Metrics Exporter\n(Freshness, Lag, Dropped Events)"]
            UI["Streamlit Dashboard\n(Realtime Visualizer & Health Panel)"]
        end
    end

    WS --> Worker
    REST --> Poller
    Worker -->|Publish JSON payload| RP
    Poller -->|Publish L2 snapshot| RP

    RP --> Consumer
    Consumer --> QualityGate
    QualityGate --> L2Engine

    QualityGate -->|Store immutable raw| Bronze
    QualityGate -->|Upsert normalized| Silver
    L2Engine -->|Publish snapshots & spreads| Gold
    Silver -->|Aggregate 1m/5m/1h| Gold

    L2Engine -.-> Prom
    Consumer -.-> Prom
    Gold -.-> UI
    Prom -.-> UI
```

---

## 2. Vòng đời kết nối WebSocket (Connection Lifecycle State Machine)

Xử lý sự cố mạng là kỹ năng bắt buộc của Data Engineer. Sơ đồ trạng thái dưới đây mô tả cách Ingestion Worker duy trì kết nối bền bỉ với Binance:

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

Đây là phần phức tạp nhất trong toàn bộ hệ thống xử lý dòng. Order Book của Binance chỉ gửi các bản ghi thay đổi (**diffs**). Để có một cuốn sổ lệnh hợp lệ, hệ thống phải tuân thủ nghiêm ngặt quy trình sau:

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
- **Công nghệ:** Python 3.11, thư viện `websockets`, `aiohttp`, `structlog`.
- **Cơ chế Backoff:** Sử dụng công thức $T_{wait} = \min(T_{max}, T_{base} \times 2^{retry}) + \text{uniform}(0, Jitter)$.
- **Non-blocking Publisher:** Sử dụng async Kafka producer để không làm nghẽn vòng lặp sự kiện (event loop) khi đẩy message vào broker.

### 4.2. Durable Buffer (Redpanda)
- **Cấu hình tối ưu Local:** 1 node broker duy nhất, tắt TLS nội bộ để đạt thông lượng cao nhất trên Docker bridge network.
- **Topics & Partitioning:**
  - `market.btc.raw-events`: 1 partition (đảm bảo thứ tự tuyệt đối theo thời gian cho một cặp `BTCUSDT`).
  - Cấu hình retention: 24 giờ hoặc tối đa 5 GB để tránh đầy ổ cứng local.

### 4.3. Curated Storage & Analytical Engine
- **Engine đề xuất:** **DuckDB** hoặc **PostgreSQL + TimescaleDB**.
- **DuckDB lợi thế:** Cực kỳ nhanh cho phân tích OLAP, lưu trữ columnar, tích hợp hoàn hảo với hệ sinh thái Python, không cần daemon riêng biệt.
- **TimescaleDB lợi thế:** Quen thuộc với SQL chuẩn, có sẵn các hàm xử lý chuỗi thời gian như `time_bucket()`, hypertable tự động partition.

### 4.4. Cơ chế Observability & Giám sát Pipeline
- **Log chuẩn hóa:** Toàn bộ component xuất log dạng JSON có context:
  ```json
  {"timestamp": "2026-11-22T15:30:00Z", "level": "INFO", "service": "orderbook-engine", "symbol": "BTCUSDT", "event": "orderbook_synced", "last_update_id": 482910482, "spread": 0.01}
  ```
- **Metrics giám sát cốt lõi:**
  1. `events_ingested_total` (Counter)
  2. `event_processing_latency_ms` (Histogram)
  3. `data_freshness_seconds` (Gauge)
  4. `orderbook_sequence_gaps_total` (Counter)
  5. `websocket_reconnects_total` (Counter)
