"""Unit tests for MT5 BFF API schemas, endpoints, and history queries."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from marketstream.config import Settings
from marketstream.contracts.mt5 import BarContract, TickContract, Timeframe
from marketstream.distribution.main import create_app
from marketstream.distribution.mt5_queries import (
    LATEST_TICK_SQL,
    TimescaleMt5Repository,
    build_bar_history_query,
)
from marketstream.distribution.schemas import (
    Mt5BarOut,
    Mt5TickOut,
    SymbolsResponse,
    SymbolSummary,
)
from marketstream.processing.mt5_normalizer import normalize_mt5_bar, normalize_mt5_tick


def _contract_tick() -> TickContract:
    return TickContract(
        broker="mt5",
        symbol="XAUUSD",
        time_msc=1_700_000_000_000,
        bid=Decimal("2000.10"),
        ask=Decimal("2000.30"),
        last=Decimal("2000.20"),
        volume=Decimal("1.5"),
        flags=6,
        received_at_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
    )


def _contract_bar() -> BarContract:
    return BarContract(
        broker="mt5",
        symbol="XAUUSD",
        timeframe=Timeframe.M5,
        open_time_ms=1_700_000_000_000,
        close_time_ms=1_700_000_300_000,
        open_price=Decimal("2000.00"),
        high_price=Decimal("2001.00"),
        low_price=Decimal("1999.50"),
        close_price=Decimal("2000.50"),
        tick_volume=120,
        real_volume=Decimal("4.0"),
        spread=20,
        is_closed=True,
        received_at_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
    )


def test_mt5_tick_schema_validates_normalized_tick_and_serializes_decimal_as_string() -> None:
    normalized = normalize_mt5_tick(
        _contract_tick(), ingested_at_utc=datetime(2026, 12, 24, 10, 0, 1, tzinfo=UTC)
    )
    out = Mt5TickOut.model_validate(normalized)
    payload = json.loads(out.model_dump_json())

    assert payload["symbol"] == "XAUUSD"
    assert payload["bid"] == "2000.10"
    assert payload["ask"] == "2000.30"
    assert payload["spread"] == "0.20"
    assert payload["mid"] == "2000.20"


def test_mt5_bar_schema_validates_normalized_bar() -> None:
    normalized = normalize_mt5_bar(
        _contract_bar(), ingested_at_utc=datetime(2026, 12, 24, 10, 0, 5, tzinfo=UTC)
    )
    out = Mt5BarOut.model_validate(normalized)

    assert out.timeframe is Timeframe.M5
    assert out.open_price == Decimal("2000.00")
    assert out.high_price == Decimal("2001.00")
    assert out.is_closed is True


def test_symbol_summary_schema_lists_timeframes() -> None:
    response = SymbolsResponse(
        symbols=[
            SymbolSummary(
                symbol="XAUUSD",
                broker="mt5",
                timeframes=[Timeframe.M1, Timeframe.M5, Timeframe.H1],
            )
        ]
    )
    dumped = response.model_dump(mode="json")
    assert dumped["symbols"][0]["timeframes"] == ["M1", "M5", "H1"]


def test_symbols_endpoint_returns_configured_mt5_symbols(tmp_path: Path) -> None:
    settings = Settings(
        mt5={
            "broker": "demobroker",
            "symbols": ["XAUUSD", "EURUSD"],
            "timeframes": ["M5", "H1"],
        }
    )
    client = TestClient(create_app(bronze_dir=tmp_path, settings=settings))

    resp = client.get("/api/v1/symbols")

    assert resp.status_code == 200
    assert resp.json() == {
        "symbols": [
            {
                "symbol": "XAUUSD",
                "broker": "demobroker",
                "timeframes": ["M5", "H1"],
            },
            {
                "symbol": "EURUSD",
                "broker": "demobroker",
                "timeframes": ["M5", "H1"],
            },
        ]
    }


class _FakeRepository:
    def __init__(self, bars=None, tick=None, ping_result: bool = True) -> None:
        self.bars = bars or []
        self.tick = tick
        self.ping_result = ping_result
        self.bar_calls: list[dict] = []
        self.tick_calls: list[dict] = []

    async def fetch_bars(self, **kwargs):
        self.bar_calls.append(kwargs)
        return self.bars

    async def fetch_latest_tick(self, **kwargs):
        self.tick_calls.append(kwargs)
        return self.tick

    async def ping(self) -> bool:
        return self.ping_result


def _normalized_bars():
    early = normalize_mt5_bar(
        _contract_bar(), ingested_at_utc=datetime(2026, 12, 24, 10, 1, tzinfo=UTC)
    )
    later = normalize_mt5_bar(
        _contract_bar().model_copy(
            update={
                "open_time_ms": 1_700_000_300_000,
                "close_time_ms": 1_700_000_600_000,
                "open_price": Decimal("2000.50"),
                "high_price": Decimal("2002.00"),
                "low_price": Decimal("2000.00"),
                "close_price": Decimal("2001.50"),
            }
        ),
        ingested_at_utc=datetime(2026, 12, 24, 10, 6, tzinfo=UTC),
    )
    return early, later


def _settings() -> Settings:
    return Settings(
        mt5={
            "broker": "mt5",
            "symbols": ["XAUUSD"],
            "timeframes": ["M1", "M5"],
        }
    )


def test_bars_endpoint_returns_history_and_forwards_query_filters(tmp_path: Path) -> None:
    early, later = _normalized_bars()
    repo = _FakeRepository(bars=[early, later])
    client = TestClient(
        create_app(
            bronze_dir=tmp_path,
            settings=_settings(),
            mt5_repository=repo,
        )
    )
    start = "2026-12-24T09:00:00+00:00"
    end = "2026-12-24T11:00:00+00:00"

    resp = client.get(
        "/api/v1/bars",
        params={
            "symbol": "xauusd",
            "timeframe": "M5",
            "limit": 100,
            "start": start,
            "end": end,
        },
    )

    assert resp.status_code == 200
    body = resp.json()
    assert body["broker"] == "mt5"
    assert body["symbol"] == "XAUUSD"
    assert body["timeframe"] == "M5"
    assert [b["open_time_ms"] for b in body["bars"]] == [
        1_700_000_000_000,
        1_700_000_300_000,
    ]
    assert body["bars"][0]["open_price"] == "2000.00"

    call = repo.bar_calls[0]
    assert call["broker"] == "mt5"
    assert call["symbol"] == "XAUUSD"
    assert call["timeframe"] is Timeframe.M5
    assert call["limit"] == 100
    assert call["start_utc"] == datetime(2026, 12, 24, 9, 0, tzinfo=UTC)
    assert call["end_utc"] == datetime(2026, 12, 24, 11, 0, tzinfo=UTC)


def test_bars_endpoint_rejects_unknown_symbol_bad_range_and_naive_times(tmp_path: Path) -> None:
    repo = _FakeRepository()
    client = TestClient(create_app(bronze_dir=tmp_path, settings=_settings(), mt5_repository=repo))

    assert (
        client.get("/api/v1/bars", params={"symbol": "US30", "timeframe": "M5"}).status_code == 404
    )
    assert (
        client.get("/api/v1/bars", params={"symbol": "XAUUSD", "timeframe": "BAD"}).status_code
        == 422
    )
    assert (
        client.get(
            "/api/v1/bars",
            params={"symbol": "XAUUSD", "timeframe": "M5", "start": "2026-12-24T09:00:00"},
        ).status_code
        == 400
    )
    assert (
        client.get(
            "/api/v1/bars",
            params={
                "symbol": "XAUUSD",
                "timeframe": "M5",
                "start": "2026-12-24T10:00:00Z",
                "end": "2026-12-24T09:00:00Z",
            },
        ).status_code
        == 400
    )
    assert repo.bar_calls == []


def test_bar_history_query_builds_optional_time_filters() -> None:
    sql, params = build_bar_history_query(
        broker="mt5",
        symbol="XAUUSD",
        timeframe=Timeframe.M5,
        limit=50,
        start_utc=datetime(2026, 12, 24, 9, 0, tzinfo=UTC),
        end_utc=datetime(2026, 12, 24, 11, 0, tzinfo=UTC),
    )

    assert "FROM candle_gold" in sql
    assert "open_time_utc >= %s" in sql
    assert "open_time_utc < %s" in sql
    assert "ORDER BY open_time_utc DESC LIMIT %s" in sql
    assert params == [
        "mt5",
        "XAUUSD",
        "M5",
        datetime(2026, 12, 24, 9, 0, tzinfo=UTC),
        datetime(2026, 12, 24, 11, 0, tzinfo=UTC),
        50,
    ]


class _FakeCursor:
    def __init__(self, rows) -> None:
        self.rows = rows

    async def fetchall(self):
        return self.rows


class _FakeConn:
    def __init__(self, rows) -> None:
        self.rows = rows
        self.calls: list[tuple[str, list]] = []

    async def execute(self, sql, params):
        self.calls.append((sql, params))
        return _FakeCursor(self.rows)


@pytest.mark.asyncio
async def test_timescale_repository_maps_rows_and_returns_ascending_bars() -> None:
    later_row = (
        "mt5",
        "XAUUSD",
        "M5",
        1_700_000_300_000,
        datetime(2023, 11, 14, 22, 18, 20, tzinfo=UTC),
        1_700_000_600_000,
        datetime(2023, 11, 14, 22, 23, 20, tzinfo=UTC),
        Decimal("2000.50"),
        Decimal("2002.00"),
        Decimal("2000.00"),
        Decimal("2001.50"),
        80,
        Decimal("2.5"),
        Decimal("25.0"),
        True,
        datetime(2026, 12, 24, 10, 6, tzinfo=UTC),
    )
    early_row = (
        "mt5",
        "XAUUSD",
        "M5",
        1_700_000_000_000,
        datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC),
        1_700_000_300_000,
        datetime(2023, 11, 14, 22, 18, 20, tzinfo=UTC),
        Decimal("2000.00"),
        Decimal("2001.00"),
        Decimal("1999.50"),
        Decimal("2000.50"),
        120,
        Decimal("4.0"),
        Decimal("20.0"),
        True,
        datetime(2026, 12, 24, 10, 1, tzinfo=UTC),
    )
    conn = _FakeConn([later_row, early_row])
    repo = TimescaleMt5Repository("postgresql://unused", conn=conn)

    bars = await repo.fetch_bars(
        broker="mt5",
        symbol="XAUUSD",
        timeframe=Timeframe.M5,
        limit=2,
    )

    assert [b.open_time_ms for b in bars] == [1_700_000_000_000, 1_700_000_300_000]
    assert bars[0].open_price == Decimal("2000.00")
    assert bars[0].spread == 20
    assert len(conn.calls) == 1
    assert "ORDER BY open_time_utc DESC LIMIT %s" in conn.calls[0][0]
    assert conn.calls[0][1] == ["mt5", "XAUUSD", "M5", 2]


def test_latest_tick_endpoint_returns_tick_and_404_when_missing(tmp_path: Path) -> None:
    normalized = normalize_mt5_tick(
        _contract_tick(), ingested_at_utc=datetime(2026, 12, 24, 10, 0, 1, tzinfo=UTC)
    )
    repo = _FakeRepository(tick=normalized)
    client = TestClient(create_app(bronze_dir=tmp_path, settings=_settings(), mt5_repository=repo))

    resp = client.get("/api/v1/ticks/latest", params={"symbol": "xauusd"})

    assert resp.status_code == 200
    body = resp.json()
    assert body["broker"] == "mt5"
    assert body["symbol"] == "XAUUSD"
    assert body["tick"]["time_msc"] == 1_700_000_000_000
    assert body["tick"]["bid"] == "2000.10"
    assert body["tick"]["ask"] == "2000.30"
    assert repo.tick_calls == [{"broker": "mt5", "symbol": "XAUUSD"}]

    repo.tick = None
    missing = client.get("/api/v1/ticks/latest", params={"symbol": "XAUUSD"})
    assert missing.status_code == 404
    assert client.get("/api/v1/ticks/latest", params={"symbol": "US30"}).status_code == 404


class _FakeOneCursor:
    def __init__(self, row) -> None:
        self.row = row

    async def fetchone(self):
        return self.row


class _FakeOneConn:
    def __init__(self, row) -> None:
        self.row = row
        self.calls: list[tuple[str, list]] = []

    async def execute(self, sql, params=None):
        self.calls.append((sql, params))
        return _FakeOneCursor(self.row)


@pytest.mark.asyncio
async def test_timescale_repository_fetches_latest_tick_and_ping() -> None:
    row = (
        "mt5",
        "XAUUSD",
        1_700_000_000_000,
        datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC),
        Decimal("2000.10"),
        Decimal("2000.30"),
        Decimal("0.20"),
        Decimal("2000.20"),
        Decimal("2000.20"),
        Decimal("1.5"),
        6,
        datetime(2026, 12, 24, 10, 0, 1, tzinfo=UTC),
    )
    conn = _FakeOneConn(row)
    repo = TimescaleMt5Repository("postgresql://unused", conn=conn)

    tick = await repo.fetch_latest_tick(broker="mt5", symbol="XAUUSD")

    assert tick is not None
    assert tick.symbol == "XAUUSD"
    assert tick.bid == Decimal("2000.10")
    assert tick.spread == Decimal("0.20")
    assert tick.mid == Decimal("2000.20")
    assert conn.calls[0][0] == LATEST_TICK_SQL
    assert conn.calls[0][1] == ["mt5", "XAUUSD"]
    assert await repo.ping() is True
    assert conn.calls[1][0] == "SELECT 1"

    conn.row = None
    assert await repo.fetch_latest_tick(broker="mt5", symbol="XAUUSD") is None


def test_status_endpoint_reports_healthy_and_degraded_database(tmp_path: Path) -> None:
    repo = _FakeRepository(ping_result=True)
    client = TestClient(create_app(bronze_dir=tmp_path, settings=_settings(), mt5_repository=repo))

    healthy = client.get("/api/v1/status")
    assert healthy.status_code == 200
    body = healthy.json()
    assert body["status"] == "ok"
    assert body["service"] == "marketstream-distribution"
    assert body["database"] == "ok"
    assert body["broker"] == "mt5"
    assert body["symbols"] == ["XAUUSD"]
    assert body["timeframes"] == ["M1", "M5"]
    assert datetime.fromisoformat(body["server_time_utc"]).tzinfo is not None

    repo.ping_result = False
    degraded = client.get("/api/v1/status")
    assert degraded.status_code == 200
    assert degraded.json()["status"] == "degraded"
    assert degraded.json()["database"] == "unavailable"
