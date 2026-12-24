"""TimescaleDB Silver & Gold idempotent writer and Bronze replay helper."""

import json
from pathlib import Path
from typing import Any

import psycopg

from marketstream.contracts.events import (
    BinanceKlineContract,
    BinanceTradeContract,
    validate_market_event,
)
from marketstream.processing.normalizer import (
    NormalizedCandle,
    NormalizedTrade,
    normalize_kline,
    normalize_trade,
)
from marketstream.processing.orderbook import OrderBookSnapshotGold
from marketstream.storage.bronze import BronzeParquetReader

UPSERT_TRADE_SQL = """
INSERT INTO trade_silver (
    trade_id, symbol, price, quantity, quote_quantity,
    is_buyer_maker, trade_time_ms, trade_time_utc, ingested_at_utc
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (symbol, trade_id, trade_time_utc) DO NOTHING;
"""

UPSERT_CANDLE_SQL = """
INSERT INTO ohlcv_candle_gold (
    symbol, interval, open_time_ms, open_time_utc, close_time_ms,
    open_price, high_price, low_price, close_price,
    base_volume, quote_volume, trade_count, is_closed
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (symbol, interval, open_time_utc) DO UPDATE SET
    close_time_ms = EXCLUDED.close_time_ms,
    open_price = EXCLUDED.open_price,
    high_price = EXCLUDED.high_price,
    low_price = EXCLUDED.low_price,
    close_price = EXCLUDED.close_price,
    base_volume = EXCLUDED.base_volume,
    quote_volume = EXCLUDED.quote_volume,
    trade_count = EXCLUDED.trade_count,
    is_closed = EXCLUDED.is_closed;
"""

INSERT_ORDERBOOK_SQL = """
INSERT INTO order_book_snapshot_gold (
    snapshot_id, symbol, last_update_id, snapshot_time_utc,
    best_bid_price, best_bid_qty, best_ask_price, best_ask_qty,
    spread, mid_price, top_10_bids, top_10_asks, sync_status
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s)
ON CONFLICT (symbol, snapshot_id, snapshot_time_utc) DO NOTHING;
"""


class TimescaleWriter:
    """Async PostgreSQL / TimescaleDB writer with idempotent Silver & Gold upserts."""

    def __init__(self, dsn: str, conn: Any = None) -> None:
        self.dsn = dsn
        self._conn = conn

    async def connect(self) -> None:
        if self._conn is None:
            self._conn = await psycopg.AsyncConnection.connect(self.dsn, autocommit=True)

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()

    async def ensure_schema(self) -> None:
        if self._conn is None:
            raise RuntimeError("TimescaleWriter is not connected")
        ddl = (Path(__file__).with_name("schema.sql")).read_text(encoding="utf-8")
        migrations_dir = Path(__file__).with_name("migrations")
        if migrations_dir.exists():
            for migration in sorted(migrations_dir.glob("*.sql")):
                ddl += "\n" + migration.read_text(encoding="utf-8")
        await self._conn.execute(ddl)

    async def upsert_trade(self, trade: NormalizedTrade) -> None:
        if self._conn is None:
            raise RuntimeError("TimescaleWriter is not connected")
        await self._conn.execute(
            UPSERT_TRADE_SQL,
            (
                trade.trade_id,
                trade.symbol,
                trade.price,
                trade.quantity,
                trade.quote_quantity,
                trade.is_buyer_maker,
                trade.trade_time_ms,
                trade.trade_time_utc,
                trade.ingested_at_utc,
            ),
        )

    async def upsert_candle(self, candle: NormalizedCandle) -> None:
        if self._conn is None:
            raise RuntimeError("TimescaleWriter is not connected")
        await self._conn.execute(
            UPSERT_CANDLE_SQL,
            (
                candle.symbol,
                candle.interval,
                candle.open_time_ms,
                candle.open_time_utc,
                candle.close_time_ms,
                candle.open_price,
                candle.high_price,
                candle.low_price,
                candle.close_price,
                candle.base_volume,
                candle.quote_volume,
                candle.trade_count,
                candle.is_closed,
            ),
        )

    async def insert_orderbook_snapshot(self, snapshot: OrderBookSnapshotGold) -> None:
        if self._conn is None:
            raise RuntimeError("TimescaleWriter is not connected")
        if snapshot.sync_status != "SYNCHRONIZED":
            raise ValueError("Refusing to persist non-synchronized order book snapshot")
        await self._conn.execute(
            INSERT_ORDERBOOK_SQL,
            (
                snapshot.snapshot_id,
                snapshot.symbol,
                snapshot.last_update_id,
                snapshot.snapshot_time_utc,
                snapshot.best_bid_price,
                snapshot.best_bid_qty,
                snapshot.best_ask_price,
                snapshot.best_ask_qty,
                snapshot.spread,
                snapshot.mid_price,
                json.dumps(snapshot.top_10_bids),
                json.dumps(snapshot.top_10_asks),
                snapshot.sync_status,
            ),
        )


async def replay_bronze_to_timescale(bronze_dir: Path, writer: TimescaleWriter) -> int:
    """Replay all Bronze Parquet events idempotently into TimescaleDB."""
    reader = BronzeParquetReader(bronze_dir)
    processed = 0
    for env in reader.iter_envelopes():
        payload = env["payload"]
        contract = validate_market_event(payload, ingest_time_ms=int(payload.get("E", 0)) + 1000)
        if isinstance(contract, BinanceTradeContract):
            await writer.upsert_trade(normalize_trade(contract))
            processed += 1
        elif isinstance(contract, BinanceKlineContract):
            await writer.upsert_candle(normalize_kline(contract))
            processed += 1
    return processed
