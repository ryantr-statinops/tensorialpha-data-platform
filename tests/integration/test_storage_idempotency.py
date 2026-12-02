"""Integration tests verifying Bronze replay and Silver/Gold idempotency."""

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from marketstream.storage.bronze import BronzeParquetWriter
from marketstream.storage.timescale import (
    UPSERT_CANDLE_SQL,
    UPSERT_TRADE_SQL,
    TimescaleWriter,
    replay_bronze_to_timescale,
)


class _InMemoryIdempotentConn:
    """Simulates TimescaleDB ON CONFLICT DO NOTHING / DO UPDATE semantics."""

    def __init__(self) -> None:
        self.trades: dict[tuple, tuple] = {}
        self.candles: dict[tuple, tuple] = {}

    async def execute(self, sql: str, params: tuple = ()) -> None:
        if sql == UPSERT_TRADE_SQL:
            key = (params[1], params[0], params[7])  # (symbol, trade_id, trade_time_utc)
            if key not in self.trades:
                self.trades[key] = params
        elif sql == UPSERT_CANDLE_SQL:
            key = (params[0], params[1], params[3])  # (symbol, interval, open_time_utc)
            self.candles[key] = params

    async def close(self) -> None:
        return None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_double_replay_bronze_is_strictly_idempotent(tmp_path: Path) -> None:
    bronze = BronzeParquetWriter(tmp_path)
    ts = datetime(2026, 12, 2, 11, 0, 0, tzinfo=timezone.utc)

    bronze.write_events(
        [
            {
                "event_id": "t1",
                "symbol": "BTCUSDT",
                "payload": {
                    "e": "trade",
                    "E": 1700000000100,
                    "s": "BTCUSDT",
                    "t": 1001,
                    "p": "95000.00",
                    "q": "0.10",
                    "T": 1700000000090,
                    "m": False,
                },
            },
            {
                "event_id": "k1",
                "symbol": "BTCUSDT",
                "payload": {
                    "e": "kline",
                    "E": 1700000000200,
                    "s": "BTCUSDT",
                    "k": {
                        "t": 1700000000000,
                        "T": 1700000059999,
                        "s": "BTCUSDT",
                        "i": "1m",
                        "o": "95000.00",
                        "c": "95050.00",
                        "h": "95100.00",
                        "l": "94900.00",
                        "v": "5.0",
                        "q": "475000.0",
                        "n": 10,
                        "x": True,
                    },
                },
            },
        ],
        partition_time_utc=ts,
    )

    conn = _InMemoryIdempotentConn()
    writer = TimescaleWriter("postgresql://unused", conn=conn)

    count_run_1 = await replay_bronze_to_timescale(tmp_path, writer)
    count_run_2 = await replay_bronze_to_timescale(tmp_path, writer)

    assert count_run_1 == 2
    assert count_run_2 == 2
    assert len(conn.trades) == 1
    assert len(conn.candles) == 1
    stored_trade = next(iter(conn.trades.values()))
    assert isinstance(stored_trade[2], Decimal)
    assert stored_trade[4] == Decimal("9500.0000")
