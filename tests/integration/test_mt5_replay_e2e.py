"""End-to-end MT5 replay test: replay client -> pollers -> processor -> BFF.

This exercises the full MT5-first path (ReplayMt5Client through the real
pollers, envelope publisher format, Bronze writer, processor, and BFF REST /
WebSocket gateway) without needing a Wine terminal, Redpanda, or TimescaleDB.
"""

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from marketstream.config import Settings
from marketstream.contracts.mt5 import Timeframe
from marketstream.distribution.main import create_app
from marketstream.distribution.ws_gateway import DeltaBroadcaster, Mt5GatewayConsumer
from marketstream.ingestion.mt5_client import RawBar, RawTick
from marketstream.ingestion.mt5_main import create_pollers
from marketstream.ingestion.mt5_publisher import envelope_for_contract
from marketstream.ingestion.mt5_replay import ReplayMt5Client
from marketstream.processing.mt5_normalizer import NormalizedMt5Bar, NormalizedMt5Tick
from marketstream.processing.mt5_processor import Mt5EventProcessor
from marketstream.storage.bronze import (
    MT5_PARTITION_COLUMNS,
    BronzeParquetReader,
    BronzeParquetWriter,
)

TICK_TIME_MSC = 1_700_000_000_000
BAR_OPEN_SEC = 1_700_000_000


class _Mt5Store:
    """In-memory TimescaleDB stand-in implementing writer + repository APIs."""

    def __init__(self) -> None:
        self.ticks: list[NormalizedMt5Tick] = []
        self.bars: list[NormalizedMt5Bar] = []

    async def upsert_mt5_tick(self, tick: NormalizedMt5Tick) -> None:
        if tick not in self.ticks:
            self.ticks.append(tick)

    async def upsert_mt5_bar(self, bar: NormalizedMt5Bar) -> None:
        self.bars = [b for b in self.bars if b.open_time_ms != bar.open_time_ms]
        self.bars.append(bar)

    async def fetch_bars(
        self,
        *,
        broker: str,
        symbol: str,
        timeframe: Timeframe,
        limit: int,
        start_utc: datetime | None = None,
        end_utc: datetime | None = None,
    ) -> list[NormalizedMt5Bar]:
        rows = [
            b
            for b in self.bars
            if b.broker == broker
            and b.symbol == symbol
            and b.timeframe is timeframe
            and (start_utc is None or b.open_time_utc >= start_utc)
            and (end_utc is None or b.open_time_utc < end_utc)
        ]
        rows.sort(key=lambda b: b.open_time_utc, reverse=True)
        rows = rows[:limit]
        rows.reverse()
        return rows

    async def fetch_latest_tick(self, *, broker: str, symbol: str) -> NormalizedMt5Tick | None:
        rows = [t for t in self.ticks if t.broker == broker and t.symbol == symbol]
        if not rows:
            return None
        return max(rows, key=lambda t: (t.time_utc, t.time_msc))

    async def ping(self) -> bool:
        return True


def _settings() -> Settings:
    return Settings(
        mt5={
            "enabled": True,
            "broker": "mt5",
            "broker_timezone": "UTC",
            "symbols": ["XAUUSD"],
            "timeframes": ["M5"],
        }
    )


def _replay_client() -> ReplayMt5Client:
    return ReplayMt5Client(
        ticks_by_symbol={
            "XAUUSD": [
                RawTick(
                    time_msc=TICK_TIME_MSC,
                    bid=Decimal("2000.10"),
                    ask=Decimal("2000.30"),
                    last=Decimal("2000.20"),
                    volume=Decimal("1.5"),
                    flags=6,
                )
            ]
        },
        bars_by_symbol_timeframe={
            ("XAUUSD", Timeframe.M5): [
                RawBar(
                    time=BAR_OPEN_SEC,
                    open=Decimal("2000.00"),
                    high=Decimal("2001.00"),
                    low=Decimal("1999.50"),
                    close=Decimal("2000.50"),
                    tick_volume=120,
                    spread=20,
                    real_volume=Decimal("4.0"),
                )
            ]
        },
    )


async def _run_replay_pipeline(
    bronze_dir: Path,
) -> tuple[_Mt5Store, list[tuple[str, dict]]]:
    """Drive replay -> pollers -> envelopes -> processor -> Bronze/store."""
    settings = _settings()
    store = _Mt5Store()
    bronze = BronzeParquetWriter(bronze_dir, partition_columns=MT5_PARTITION_COLUMNS)
    processor = Mt5EventProcessor(bronze=bronze, timescale=store)
    published: list[tuple[str, dict]] = []

    async def on_contract(contract) -> None:
        envelope = envelope_for_contract(contract)
        topic = settings.mt5.topic_for(contract.symbol, envelope["stream_type"])
        published.append((topic, envelope))
        await processor.process_envelope(envelope)

    tick_poller, bar_poller = create_pollers(
        settings,
        _replay_client(),
        on_contract,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
    )
    assert await tick_poller.poll_once() == 1
    assert await bar_poller.poll_once() == 1
    return store, published


@pytest.mark.integration
async def test_mt5_replay_pipeline_writes_bronze_and_store(tmp_path: Path) -> None:
    store, published = await _run_replay_pipeline(tmp_path)

    assert [topic for topic, _ in published] == [
        "market.xauusd.ticks",
        "market.xauusd.bars",
    ]
    assert len(store.ticks) == 1
    assert store.ticks[0].spread == Decimal("0.20")
    assert store.ticks[0].mid == Decimal("2000.20")
    assert len(store.bars) == 1
    assert store.bars[0].close_price == Decimal("2000.50")

    bronze_files = BronzeParquetReader(tmp_path).list_files()
    assert len(bronze_files) == 2
    joined = " ".join(str(p) for p in bronze_files)
    assert "symbol=XAUUSD/stream=tick" in joined
    assert "symbol=XAUUSD/stream=bar" in joined
    assert len(BronzeParquetReader(tmp_path).iter_envelopes()) == 2


@pytest.mark.integration
def test_mt5_replay_e2e_serves_bff_rest_and_websocket(tmp_path: Path) -> None:
    store, published = asyncio.run(_run_replay_pipeline(tmp_path))
    broadcaster = DeltaBroadcaster()
    settings = _settings()
    with TestClient(
        create_app(
            bronze_dir=tmp_path,
            broadcaster=broadcaster,
            settings=settings,
            mt5_repository=store,
        )
    ) as client:
        symbols = client.get("/api/v1/symbols")
        assert symbols.status_code == 200
        assert symbols.json()["symbols"][0]["symbol"] == "XAUUSD"

        bars = client.get(
            "/api/v1/bars", params={"symbol": "XAUUSD", "timeframe": "M5", "limit": 10}
        )
        assert bars.status_code == 200
        assert bars.json()["bars"][0]["close_price"] == "2000.50"
        assert bars.json()["bars"][0]["open_time_ms"] == BAR_OPEN_SEC * 1000

        latest = client.get("/api/v1/ticks/latest", params={"symbol": "XAUUSD"})
        assert latest.status_code == 200
        assert latest.json()["tick"]["bid"] == "2000.10"
        assert latest.json()["tick"]["time_msc"] == TICK_TIME_MSC

        status = client.get("/api/v1/status")
        assert status.status_code == 200
        assert status.json()["status"] == "ok"
        assert status.json()["database"] == "ok"

        # WebSocket: replay the published tick envelope through the gateway
        # consumer and assert the connected client receives the delta.
        tick_topic, tick_envelope = published[0]
        consumer = Mt5GatewayConsumer(
            bootstrap_servers="unused:9092",
            topics=[tick_topic],
            broadcaster=broadcaster,
        )
        with client.websocket_connect("/ws/stream?streams=ticks,bars") as ws:
            assert broadcaster.client_count == 1
            assert client.portal is not None
            delivered = client.portal.call(
                consumer.process_message, tick_topic, json.dumps(tick_envelope)
            )
            assert delivered == 1
            message = ws.receive_json()
            assert message["stream"] == "ticks"
            assert message["symbol"] == "XAUUSD"
            assert message["payload"]["bid"] == "2000.10"
        assert broadcaster.client_count == 0
