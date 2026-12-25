"""Unit tests for MT5 Redpanda topic resolution and message producer."""

import pytest

from marketstream.config import Mt5Config
from marketstream.transport.producer import RedpandaProducer
from marketstream.transport.topics import mt5_topics_for_symbols, resolve_mt5_topic


@pytest.mark.unit
def test_resolve_mt5_topic_per_symbol_and_stream() -> None:
    config = Mt5Config()

    tick_topic = resolve_mt5_topic(
        {"symbol": "XAUUSD", "stream_type": "tick", "payload": {"bid": "1", "ask": "2"}},
        config,
    )
    bar_topic = resolve_mt5_topic(
        {"symbol": "eurusd", "payload": {"timeframe": "M1", "open_price": "1.08"}},
        config,
    )
    inferred_tick = resolve_mt5_topic(
        {"symbol": "GBPUSD", "payload": {"bid": "1", "ask": "2"}}, config
    )

    assert tick_topic == "market.xauusd.ticks"
    assert bar_topic == "market.eurusd.bars"
    assert inferred_tick == "market.gbpusd.ticks"


@pytest.mark.unit
def test_mt5_topics_for_symbols_dedupes_and_covers_both_streams() -> None:
    config = Mt5Config()

    topics = mt5_topics_for_symbols(config, ["XAUUSD", "EURUSD", "xauusd"])

    assert topics == [
        "market.xauusd.ticks",
        "market.xauusd.bars",
        "market.eurusd.ticks",
        "market.eurusd.bars",
    ]


@pytest.mark.unit
def test_resolve_mt5_topic_rejects_missing_symbol_and_unknown_stream() -> None:
    config = Mt5Config()

    with pytest.raises(ValueError, match="requires a symbol"):
        resolve_mt5_topic({"payload": {"bid": "1", "ask": "2"}}, config)
    with pytest.raises(ValueError, match="Unknown MT5 stream_type"):
        resolve_mt5_topic(
            {"symbol": "XAUUSD", "stream_type": "depth", "payload": {"bid": "1", "ask": "2"}},
            config,
        )


class _FakeAIOProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict, str]] = []

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def send_and_wait(self, topic: str, value: dict, key: str) -> None:
        self.sent.append((topic, value, key))


@pytest.mark.asyncio
async def test_producer_send_message_publishes_to_explicit_topic() -> None:
    fake = _FakeAIOProducer()
    producer = RedpandaProducer("localhost:19092", producer=fake)
    await producer.start()
    await producer.send_message(
        "market.xauusd.ticks",
        {"symbol": "XAUUSD", "payload": {"bid": "2000.10", "ask": "2000.30"}},
        key="XAUUSD",
    )
    await producer.stop()

    assert fake.sent == [
        (
            "market.xauusd.ticks",
            {"symbol": "XAUUSD", "payload": {"bid": "2000.10", "ask": "2000.30"}},
            "XAUUSD",
        )
    ]


@pytest.mark.asyncio
async def test_producer_send_message_requires_start() -> None:
    producer = RedpandaProducer("localhost:19092")

    with pytest.raises(RuntimeError, match="not been started"):
        await producer.send_message("market.xauusd.ticks", {}, key="XAUUSD")
