"""Unit tests for MT5 ingestion client, mapper, replay, and RPC adapter."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from marketstream.contracts.mt5 import Timeframe
from marketstream.ingestion.mt5_client import (
    Mt5Client,
    Mt5ConnectionError,
    RawBar,
    RawSymbolInfo,
    RawTick,
)


def make_raw_tick(
    time_msc: int = 1_700_000_100_123,
    bid: str = "2650.10",
    ask: str = "2650.35",
) -> RawTick:
    return RawTick(
        time_msc=time_msc,
        bid=Decimal(bid),
        ask=Decimal(ask),
        last=Decimal("2650.20"),
        volume=Decimal("3"),
        flags=6,
    )


def make_raw_bar(
    time: int = 1_700_000_040,
    timeframe: Timeframe = Timeframe.M15,
) -> RawBar:
    return RawBar(
        time=time,
        open=Decimal("1.0850"),
        high=Decimal("1.0870"),
        low=Decimal("1.0840"),
        close=Decimal("1.0860"),
        tick_volume=120,
        spread=15,
        real_volume=Decimal("450"),
    )


def make_raw_symbol_info(name: str = "XAUUSD") -> RawSymbolInfo:
    return RawSymbolInfo(
        name=name,
        description="Gold vs US Dollar",
        digits=2,
        point=Decimal("0.01"),
        trade_tick_size=Decimal("0.01"),
        trade_tick_value=Decimal("1"),
        trade_contract_size=Decimal("100"),
        volume_min=Decimal("0.01"),
        volume_max=Decimal("50"),
        volume_step=Decimal("0.01"),
        currency_profit="USD",
        currency_margin="USD",
    )


class FakeMt5Client:
    """In-memory Mt5Client test double recording every call."""

    def __init__(
        self,
        ticks_by_symbol: dict[str, list[RawTick]] | None = None,
        bars_by_symbol_timeframe: dict[tuple[str, Timeframe], list[RawBar]] | None = None,
        symbols_by_name: dict[str, RawSymbolInfo] | None = None,
        *,
        fail_connect: bool = False,
    ) -> None:
        self._ticks = ticks_by_symbol or {}
        self._bars = bars_by_symbol_timeframe or {}
        self._symbols = symbols_by_name or {}
        self._fail_connect = fail_connect
        self.connected = False
        self.calls: list[tuple[str, tuple, dict]] = []

    async def connect(self) -> None:
        self.calls.append(("connect", (), {}))
        if self._fail_connect:
            raise Mt5ConnectionError("fake terminal unreachable")
        self.connected = True

    async def disconnect(self) -> None:
        self.calls.append(("disconnect", (), {}))
        self.connected = False

    async def list_symbols(self) -> list[RawSymbolInfo]:
        self.calls.append(("list_symbols", (), {}))
        return [self._symbols[name] for name in sorted(self._symbols)]

    async def symbol_info(self, symbol: str) -> RawSymbolInfo | None:
        self.calls.append(("symbol_info", (symbol,), {}))
        return self._symbols.get(symbol.upper())

    async def fetch_ticks(self, symbol: str, start_time_utc: datetime, count: int) -> list[RawTick]:
        self.calls.append(("fetch_ticks", (symbol, start_time_utc, count), {}))
        start_ms = int(start_time_utc.timestamp() * 1000)
        rows = [t for t in self._ticks.get(symbol.upper(), []) if t.time_msc >= start_ms]
        return sorted(rows, key=lambda t: t.time_msc)[:count]

    async def fetch_bars(
        self, symbol: str, timeframe: Timeframe, start_time_utc: datetime, count: int
    ) -> list[RawBar]:
        self.calls.append(("fetch_bars", (symbol, timeframe, start_time_utc, count), {}))
        start_sec = int(start_time_utc.timestamp())
        rows = [b for b in self._bars.get((symbol.upper(), timeframe), []) if b.time >= start_sec]
        return sorted(rows, key=lambda b: b.time)[:count]


@pytest.mark.unit
async def test_fake_client_connects_fetches_and_disconnects() -> None:
    client = FakeMt5Client(
        ticks_by_symbol={"XAUUSD": [make_raw_tick(2_000), make_raw_tick(1_000)]},
        symbols_by_name={"XAUUSD": make_raw_symbol_info()},
    )
    assert isinstance(client, Mt5Client)

    await client.connect()
    ticks = await client.fetch_ticks("xauusd", datetime(1970, 1, 1, tzinfo=UTC), 1)
    info = await client.symbol_info("XAUUSD")
    await client.disconnect()

    assert client.connected is False
    assert [t.time_msc for t in ticks] == [1_000]
    assert info is not None and info.name == "XAUUSD"
    assert [call[0] for call in client.calls] == [
        "connect",
        "fetch_ticks",
        "symbol_info",
        "disconnect",
    ]


@pytest.mark.unit
async def test_fake_client_fail_connect_raises_connection_error() -> None:
    client = FakeMt5Client(fail_connect=True)

    with pytest.raises(Mt5ConnectionError):
        await client.connect()
