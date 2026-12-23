"""Unit tests for MT5 ingestion client, mapper, replay, and RPC adapter."""

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from prometheus_client import CollectorRegistry

from marketstream.config import Mt5Config
from marketstream.contracts.mt5 import BarContract, TickContract, Timeframe
from marketstream.ingestion.mt5_bar_poller import Mt5BarPoller
from marketstream.ingestion.mt5_client import (
    Mt5Client,
    Mt5ConnectionError,
    Mt5Error,
    RawBar,
    RawSymbolInfo,
    RawTick,
)
from marketstream.ingestion.mt5_main import Mt5Connector
from marketstream.ingestion.mt5_mapper import (
    broker_time_to_utc_ms,
    decimal_from,
    map_bar,
    map_tick,
)
from marketstream.ingestion.mt5_publisher import Mt5EnvelopePublisher, envelope_for_contract
from marketstream.ingestion.mt5_replay import ReplayMt5Client
from marketstream.ingestion.mt5_rpc_client import Mt5RpcClient
from marketstream.ingestion.mt5_symbols import (
    discover_symbol_specs,
    raw_symbol_info_to_spec,
    sync_configured_symbols,
    validate_configured_symbols,
)
from marketstream.ingestion.mt5_tick_poller import Mt5TickPoller
from marketstream.observability.metrics import MarketStreamMetrics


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


@pytest.mark.unit
def test_map_tick_utc_broker_keeps_milliseconds() -> None:
    received = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)

    tick = map_tick(make_raw_tick(), symbol="xauusd", received_at_utc=received)

    assert tick.symbol == "XAUUSD"
    assert tick.time_msc == 1_700_000_100_123
    assert tick.bid == Decimal("2650.10")
    assert tick.ask == Decimal("2650.35")
    assert tick.received_at_utc == received


@pytest.mark.unit
def test_map_tick_broker_timezone_shifts_wall_clock_to_utc() -> None:
    # 12:00 encoded as broker wall-clock (Asia/Bangkok, UTC+7) is 05:00 UTC.
    wall_ms = int(datetime(2024, 1, 1, 12, 0, tzinfo=UTC).timestamp() * 1000)

    tick = map_tick(
        make_raw_tick(time_msc=wall_ms),
        symbol="XAUUSD",
        broker_timezone="Asia/Bangkok",
    )

    assert tick.event_time_utc == datetime(2024, 1, 1, 5, 0, tzinfo=UTC)


@pytest.mark.unit
def test_broker_time_to_utc_ms_handles_naive_aware_and_epoch_values() -> None:
    assert broker_time_to_utc_ms(datetime(2024, 1, 1, 12, 0), "Asia/Bangkok") == int(
        datetime(2024, 1, 1, 5, 0, tzinfo=UTC).timestamp() * 1000
    )
    assert broker_time_to_utc_ms(datetime(2024, 1, 1, 12, 0, tzinfo=UTC), "Asia/Bangkok") == int(
        datetime(2024, 1, 1, 12, 0, tzinfo=UTC).timestamp() * 1000
    )
    assert broker_time_to_utc_ms(1_700_000_040, "UTC") == 1_700_000_040_000


@pytest.mark.unit
def test_decimal_from_avoids_float_artifacts() -> None:
    assert decimal_from(2650.1) == Decimal("2650.1")
    assert decimal_from(Decimal("1.0850")) == Decimal("1.0850")


@pytest.mark.unit
def test_map_bar_utc_computes_close_time_from_timeframe() -> None:
    bar = map_bar(make_raw_bar(), symbol="eurusd", timeframe=Timeframe.M15)

    assert bar.symbol == "EURUSD"
    assert bar.open_time_ms == 1_700_000_040_000
    assert bar.close_time_ms == 1_700_000_040_000 + 900_000 - 1
    assert bar.open_price == Decimal("1.0850")
    assert bar.tick_volume == 120
    assert bar.is_closed is True


@pytest.mark.unit
def test_map_bar_broker_timezone_conversion() -> None:
    wall_sec = int(datetime(2024, 1, 1, 12, 0, tzinfo=UTC).timestamp())

    bar = map_bar(
        make_raw_bar(time=wall_sec),
        symbol="EURUSD",
        timeframe=Timeframe.M15,
        broker_timezone="Asia/Bangkok",
        is_closed=False,
    )

    assert bar.open_time_utc == datetime(2024, 1, 1, 5, 0, tzinfo=UTC)
    assert bar.close_time_utc == datetime(2024, 1, 1, 5, 14, 59, 999000, tzinfo=UTC)
    assert bar.is_closed is False


@pytest.mark.unit
def test_map_bar_month_timeframe_closes_at_month_end() -> None:
    jan_open_sec = int(datetime(2024, 1, 1, tzinfo=UTC).timestamp())

    bar = map_bar(
        make_raw_bar(time=jan_open_sec),
        symbol="EURUSD",
        timeframe=Timeframe.MN1,
    )

    assert bar.close_time_utc == datetime(2024, 1, 31, 23, 59, 59, 999000, tzinfo=UTC)


def _write_replay_fixture(path: Path) -> Path:
    records = [
        {"kind": "tick", "symbol": "XAUUSD", "time_msc": 2000, "bid": "2651.0", "ask": "2651.2"},
        {"kind": "tick", "symbol": "XAUUSD", "time_msc": 1000, "bid": "2650.1", "ask": "2650.3"},
        {
            "kind": "bar",
            "symbol": "XAUUSD",
            "timeframe": "M1",
            "time": 1700000040,
            "open": "2650.0",
            "high": "2652.0",
            "low": "2649.0",
            "close": "2651.0",
            "tick_volume": 42,
            "spread": 20,
            "real_volume": "100",
        },
        {
            "kind": "symbol",
            "symbol": "XAUUSD",
            "description": "Gold",
            "digits": 2,
            "point": "0.01",
            "tick_size": "0.01",
            "trade_tick_value": "1",
            "contract_size": "100",
            "volume_min": "0.01",
            "volume_max": "50",
            "volume_step": "0.01",
            "currency_profit": "USD",
            "currency_margin": "USD",
        },
    ]
    path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
    return path


@pytest.mark.unit
async def test_replay_client_emits_sorted_ticks_bars_and_symbols(tmp_path: Path) -> None:
    client = ReplayMt5Client.from_jsonl(_write_replay_fixture(tmp_path / "replay.jsonl"))

    await client.connect()
    ticks = await client.fetch_ticks("XAUUSD", datetime(1970, 1, 1, tzinfo=UTC), 10)
    bars = await client.fetch_bars("XAUUSD", Timeframe.M1, datetime(1970, 1, 1, tzinfo=UTC), 10)
    info = await client.symbol_info("xauusd")
    await client.disconnect()

    assert [t.time_msc for t in ticks] == [1000, 2000]
    assert ticks[0].bid == Decimal("2650.1")
    assert len(bars) == 1
    assert bars[0].close == Decimal("2651.0")
    assert info is not None and info.trade_contract_size == Decimal("100")


@pytest.mark.unit
def test_replay_client_rejects_unknown_kind(tmp_path: Path) -> None:
    bad = tmp_path / "bad.jsonl"
    bad.write_text(json.dumps({"kind": "depth"}) + "\n", encoding="utf-8")

    with pytest.raises(ValueError, match="unknown replay kind"):
        ReplayMt5Client.from_jsonl(bad)


class FakeMt5Module:
    """Synchronous stand-in for the mt5linux facade used by Mt5RpcClient."""

    TIMEFRAME_M15 = 15

    def __init__(self, *, initialize_result: bool = True) -> None:
        self.initialize_result = initialize_result
        self.init_kwargs: dict | None = None
        self.shutdown_called = False
        self.tick_call: tuple | None = None
        self.bar_call: tuple | None = None
        self.ticks_result = [
            (1_700_000_100, 2650.10, 2650.35, 2650.20, 3, 1_700_000_100_123, 6, 0),
        ]
        self.bars_result = [
            {
                "time": 1_700_000_040,
                "open": 1.0850,
                "high": 1.0870,
                "low": 1.0840,
                "close": 1.0860,
                "tick_volume": 120,
                "spread": 15,
                "real_volume": 450,
            }
        ]

    def initialize(self, host: str, port: int) -> bool:
        self.init_kwargs = {"host": host, "port": port}
        return self.initialize_result

    def shutdown(self) -> None:
        self.shutdown_called = True

    def symbols_get(self) -> list:
        return [make_raw_symbol_info()]

    def symbol_info(self, symbol: str):
        if symbol.upper() != "XAUUSD":
            return None
        return SimpleNamespace(
            name="XAUUSD",
            description="Gold",
            digits=2,
            point=0.01,
            trade_tick_size=0.01,
            trade_tick_value=1.0,
            trade_contract_size=100.0,
            volume_min=0.01,
            volume_max=50.0,
            volume_step=0.01,
            currency_profit="USD",
            currency_margin="USD",
        )

    def copy_ticks_from(self, symbol: str, start: datetime, count: int):
        self.tick_call = (symbol, start, count)
        return self.ticks_result

    def copy_rates_from(self, symbol: str, timeframe: int, start: datetime, count: int):
        self.bar_call = (symbol, timeframe, start, count)
        return self.bars_result


@pytest.mark.unit
async def test_rpc_client_connect_fetch_and_disconnect() -> None:
    module = FakeMt5Module()
    client = Mt5RpcClient(host="mt5-terminal", port=18812, module=module)

    await client.connect()
    ticks = await client.fetch_ticks("XAUUSD", datetime(2024, 1, 1, tzinfo=UTC), 10)
    bars = await client.fetch_bars("EURUSD", Timeframe.M15, datetime(2024, 1, 1, tzinfo=UTC), 5)
    info = await client.symbol_info("XAUUSD")
    await client.disconnect()

    assert module.init_kwargs == {"host": "mt5-terminal", "port": 18812}
    assert ticks[0].time_msc == 1_700_000_100_123
    assert ticks[0].bid == Decimal("2650.1")
    assert bars[0].time == 1_700_000_040
    assert bars[0].close == Decimal("1.086")
    assert module.bar_call is not None and module.bar_call[1] == 15
    assert info is not None and info.trade_contract_size == Decimal("100.0")
    assert module.shutdown_called is True


@pytest.mark.unit
async def test_rpc_client_maps_initialize_failure_to_connection_error() -> None:
    client = Mt5RpcClient(module=FakeMt5Module(initialize_result=False))

    with pytest.raises(Mt5ConnectionError, match="initialize failed"):
        await client.connect()


@pytest.mark.unit
async def test_rpc_client_requires_connect_and_maps_none_results() -> None:
    module = FakeMt5Module()
    client = Mt5RpcClient(module=module)

    with pytest.raises(Mt5ConnectionError, match="not connected"):
        await client.fetch_ticks("XAUUSD", datetime(2024, 1, 1, tzinfo=UTC), 1)

    await client.connect()
    module.ticks_result = None
    with pytest.raises(Mt5Error, match="copy_ticks_from failed"):
        await client.fetch_ticks("XAUUSD", datetime(2024, 1, 1, tzinfo=UTC), 1)
    await client.disconnect()


@pytest.mark.unit
async def test_rpc_client_without_mt5linux_raises_connection_error() -> None:
    client = Mt5RpcClient(module=None)

    with pytest.raises(Mt5ConnectionError, match="mt5linux"):
        await client.connect()


@pytest.mark.unit
def test_raw_symbol_info_converts_to_spec() -> None:
    spec = raw_symbol_info_to_spec(make_raw_symbol_info("XAUUSD"), broker="DemoBroker")

    assert spec.symbol == "XAUUSD"
    assert spec.broker == "demobroker"
    assert spec.tick_size == Decimal("0.01")
    assert spec.contract_size == Decimal("100")


@pytest.mark.unit
async def test_discover_and_sync_configured_symbols() -> None:
    client = FakeMt5Client(
        symbols_by_name={
            "XAUUSD": make_raw_symbol_info("XAUUSD"),
            "EURUSD": make_raw_symbol_info("EURUSD"),
            "GBPUSD": make_raw_symbol_info("GBPUSD"),
        }
    )

    specs = await discover_symbol_specs(client)
    selected = await sync_configured_symbols(client, ["eurusd", "XAUUSD"])

    assert set(specs) == {"XAUUSD", "EURUSD", "GBPUSD"}
    assert list(selected) == ["EURUSD", "XAUUSD"]


@pytest.mark.unit
def test_validate_configured_symbols_reports_missing_symbols() -> None:
    specs = {"XAUUSD": raw_symbol_info_to_spec(make_raw_symbol_info("XAUUSD"))}

    with pytest.raises(Mt5Error, match="US30"):
        validate_configured_symbols(["XAUUSD", "US30"], specs)


class FlakyMt5Client(FakeMt5Client):
    """Fake client whose first fetch_ticks calls fail transiently."""

    def __init__(self, *, failures: int = 1, **kwargs) -> None:
        super().__init__(**kwargs)
        self._failures_left = failures

    async def fetch_ticks(self, symbol, start_time_utc, count):
        if self._failures_left > 0:
            self._failures_left -= 1
            raise Mt5ConnectionError("transient terminal hiccup")
        return await super().fetch_ticks(symbol, start_time_utc, count)


@pytest.mark.unit
async def test_tick_poller_emits_once_and_dedupes_overlapping_polls() -> None:
    client = FakeMt5Client(
        ticks_by_symbol={
            "XAUUSD": [
                make_raw_tick(2_000),
                make_raw_tick(1_000),
                make_raw_tick(1_000, bid="2650.20"),
            ]
        }
    )
    received: list[TickContract] = []

    async def on_tick(contract: TickContract) -> None:
        received.append(contract)

    poller = Mt5TickPoller(
        client,
        symbols=["XAUUSD"],
        on_contract=on_tick,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
    )

    assert await poller.poll_once() == 3
    assert await poller.poll_once() == 0
    assert [t.time_msc for t in received] == [1000, 1000, 2000]
    assert received[1].bid == Decimal("2650.20")


@pytest.mark.unit
async def test_tick_poller_retries_after_transient_error() -> None:
    client = FlakyMt5Client(
        failures=1,
        ticks_by_symbol={"XAUUSD": [make_raw_tick(1_000)]},
    )
    received: list[TickContract] = []

    async def on_tick(contract: TickContract) -> None:
        received.append(contract)

    poller = Mt5TickPoller(
        client,
        symbols=["XAUUSD"],
        on_contract=on_tick,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
    )

    assert await poller.poll_once() == 0
    assert await poller.poll_once() == 1
    assert len(received) == 1


@pytest.mark.unit
async def test_tick_poller_run_loop_stops_on_event() -> None:
    client = FakeMt5Client(ticks_by_symbol={"XAUUSD": [make_raw_tick(1_000)]})
    received: list[TickContract] = []

    async def on_tick(contract: TickContract) -> None:
        received.append(contract)

    poller = Mt5TickPoller(
        client,
        symbols=["XAUUSD"],
        on_contract=on_tick,
        poll_interval_sec=0.01,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
    )
    stop_event = asyncio.Event()
    task = asyncio.create_task(poller.run(stop_event))
    try:
        for _ in range(100):
            if received:
                break
            await asyncio.sleep(0.01)
    finally:
        stop_event.set()
        await asyncio.wait_for(task, timeout=2)

    assert len(received) == 1


@pytest.mark.unit
async def test_bar_poller_emits_closed_bars_once_and_skips_partial() -> None:
    now_sec = int(datetime.now(UTC).timestamp())
    client = FakeMt5Client(
        bars_by_symbol_timeframe={
            ("EURUSD", Timeframe.M15): [
                make_raw_bar(time=1_700_000_040),
                make_raw_bar(time=now_sec),
            ],
            ("EURUSD", Timeframe.M1): [make_raw_bar(time=1_700_000_040)],
        }
    )
    received: list[BarContract] = []

    async def on_bar(contract: BarContract) -> None:
        received.append(contract)

    poller = Mt5BarPoller(
        client,
        symbols=["EURUSD"],
        timeframes=[Timeframe.M15, Timeframe.M1],
        on_contract=on_bar,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
    )

    assert await poller.poll_once() == 2
    assert await poller.poll_once() == 0
    assert {(b.symbol, b.timeframe) for b in received} == {
        ("EURUSD", Timeframe.M15),
        ("EURUSD", Timeframe.M1),
    }
    assert all(b.is_closed for b in received)


def _connected_mt5_demo():
    client = FakeMt5Client(
        ticks_by_symbol={"XAUUSD": [make_raw_tick(1_000)]},
        bars_by_symbol_timeframe={("EURUSD", Timeframe.M15): [make_raw_bar()]},
    )
    received: list = []

    async def on_contract(contract) -> None:
        received.append(contract)

    tick_poller = Mt5TickPoller(
        client,
        symbols=["XAUUSD"],
        on_contract=on_contract,
        poll_interval_sec=0.01,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
    )
    bar_poller = Mt5BarPoller(
        client,
        symbols=["EURUSD"],
        timeframes=[Timeframe.M15],
        on_contract=on_contract,
        poll_interval_sec=0.01,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
    )
    return client, received, tick_poller, bar_poller


async def _wait_until(predicate, attempts: int = 100) -> None:
    for _ in range(attempts):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met within timeout")


@pytest.mark.unit
async def test_connector_lifecycle_start_poll_stop_is_graceful() -> None:
    client, received, tick_poller, bar_poller = _connected_mt5_demo()
    connector = Mt5Connector(client, tick_poller=tick_poller, bar_poller=bar_poller)

    await connector.start()
    await _wait_until(lambda: len(received) >= 2)
    await connector.stop()
    await connector.stop()  # idempotent

    assert connector.running is False
    assert client.connected is False
    assert {type(item).__name__ for item in received} == {"TickContract", "BarContract"}


@pytest.mark.unit
async def test_connector_run_exits_on_request_stop() -> None:
    client, received, tick_poller, bar_poller = _connected_mt5_demo()
    connector = Mt5Connector(client, tick_poller=tick_poller, bar_poller=bar_poller)

    task = asyncio.create_task(connector.run())
    await _wait_until(lambda: len(received) >= 1)
    connector.request_stop()
    await asyncio.wait_for(task, timeout=2)

    assert connector.running is False
    assert client.connected is False


class RecordingProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict, str]] = []

    async def send_message(self, topic: str, value: dict, key: str) -> None:
        self.sent.append((topic, value, key))


@pytest.mark.unit
async def test_publisher_routes_ticks_and_bars_with_symbol_keys() -> None:
    producer = RecordingProducer()
    publisher = Mt5EnvelopePublisher(producer, Mt5Config())
    tick = map_tick(make_raw_tick(), symbol="XAUUSD")
    bar = map_bar(make_raw_bar(), symbol="EURUSD", timeframe=Timeframe.M15)

    await publisher(tick)
    envelope = await publisher.publish(bar)

    assert producer.sent[0][0] == "market.xauusd.ticks"
    assert producer.sent[0][2] == "XAUUSD"
    assert producer.sent[0][1]["stream_type"] == "tick"
    assert producer.sent[0][1]["payload"]["bid"] == "2650.10"
    assert producer.sent[1][0] == "market.eurusd.bars"
    assert producer.sent[1][2] == "EURUSD"
    assert envelope["payload"]["timeframe"] == "M15"
    assert envelope["source"] == "mt5"


@pytest.mark.unit
def test_envelope_for_contract_is_jsonable_and_deterministic() -> None:
    tick = map_tick(make_raw_tick(), symbol="XAUUSD")
    ingested = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)

    envelope = envelope_for_contract(tick, event_id="evt-1", ingested_at_utc=ingested)

    assert envelope["event_id"] == "evt-1"
    assert envelope["ingested_at_utc"] == "2026-12-20T01:00:00+00:00"
    assert envelope["payload"]["received_at_utc"].endswith("+00:00")
    json.dumps(envelope)  # must not raise on Decimal/datetime/Timeframe values


@pytest.mark.unit
async def test_pollers_record_mt5_metrics() -> None:
    registry = CollectorRegistry()
    metrics = MarketStreamMetrics(registry=registry)
    client = FakeMt5Client(
        ticks_by_symbol={"XAUUSD": [make_raw_tick(1_000)]},
        bars_by_symbol_timeframe={("XAUUSD", Timeframe.M15): [make_raw_bar()]},
    )

    async def on_contract(contract) -> None:
        return None

    tick_poller = Mt5TickPoller(
        client,
        symbols=["XAUUSD"],
        on_contract=on_contract,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
        metrics=metrics,
    )
    bar_poller = Mt5BarPoller(
        client,
        symbols=["XAUUSD"],
        timeframes=[Timeframe.M15],
        on_contract=on_contract,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
        metrics=metrics,
    )

    await tick_poller.poll_once()
    await bar_poller.poll_once()

    assert registry.get_sample_value("mt5_ticks_polled_total", {"symbol": "XAUUSD"}) == 1.0
    assert (
        registry.get_sample_value("mt5_bars_polled_total", {"symbol": "XAUUSD", "timeframe": "M15"})
        == 1.0
    )
    assert registry.get_sample_value("mt5_last_tick_age_seconds", {"symbol": "XAUUSD"}) is not None


@pytest.mark.unit
async def test_tick_poller_records_poll_errors() -> None:
    registry = CollectorRegistry()
    metrics = MarketStreamMetrics(registry=registry)
    client = FlakyMt5Client(
        failures=1,
        ticks_by_symbol={"XAUUSD": [make_raw_tick(1_000)]},
    )

    async def on_contract(contract) -> None:
        return None

    poller = Mt5TickPoller(
        client,
        symbols=["XAUUSD"],
        on_contract=on_contract,
        start_utc=datetime(1970, 1, 1, tzinfo=UTC),
        metrics=metrics,
    )

    assert await poller.poll_once() == 0
    assert (
        registry.get_sample_value(
            "mt5_poll_errors_total",
            {"symbol": "XAUUSD", "error_type": "Mt5ConnectionError"},
        )
        == 1.0
    )
