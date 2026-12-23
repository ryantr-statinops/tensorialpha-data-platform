"""Unit and chaos tests for Redpanda producer routing and DLQ handling."""

import json

import pytest
from prometheus_client import CollectorRegistry

from marketstream.config import Mt5Config, TopicsConfig
from marketstream.observability.metrics import MarketStreamMetrics
from marketstream.transport.consumer import RedpandaConsumer
from marketstream.transport.producer import RedpandaProducer, resolve_topic_for_envelope
from marketstream.transport.topics import mt5_topics_for_symbols, resolve_mt5_topic


def test_resolve_topic_for_envelope() -> None:
    topics = TopicsConfig()
    assert (
        resolve_topic_for_envelope({"payload": {"e": "trade"}}, topics) == "market.btcusdt.trades"
    )
    assert (
        resolve_topic_for_envelope({"payload": {"e": "kline"}}, topics) == "market.btcusdt.klines"
    )
    assert (
        resolve_topic_for_envelope({"payload": {"e": "depthUpdate"}}, topics)
        == "market.btcusdt.depth-diffs"
    )
    with pytest.raises(ValueError, match="Unknown event_type"):
        resolve_topic_for_envelope({"payload": {"e": "unknown"}}, topics)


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
async def test_producer_sends_to_canonical_topic() -> None:
    fake = _FakeAIOProducer()
    producer = RedpandaProducer("localhost:19092", TopicsConfig(), producer=fake)
    await producer.start()
    await producer.send_envelope({"symbol": "BTCUSDT", "payload": {"e": "trade", "p": "95000"}})
    await producer.stop()

    assert len(fake.sent) == 1
    assert fake.sent[0][0] == "market.btcusdt.trades"
    assert fake.sent[0][2] == "BTCUSDT"


@pytest.mark.asyncio
async def test_consumer_routes_malformed_payload_to_dlq_without_crashing() -> None:
    valid_events: list = []
    dead_letters: list[tuple[bytes | str, str]] = []
    registry = CollectorRegistry()
    metrics = MarketStreamMetrics(registry=registry)

    async def on_valid(env, contract) -> None:
        valid_events.append(contract)

    async def on_dlq(raw, reason: str) -> None:
        dead_letters.append((raw, reason))

    consumer = RedpandaConsumer(
        bootstrap_servers="localhost:19092",
        topics=["market.btcusdt.trades"],
        group_id="test-group",
        on_valid_event=on_valid,
        on_dead_letter=on_dlq,
        metrics=metrics,
    )

    bad_payload = json.dumps(
        {
            "symbol": "BTCUSDT",
            "payload": {
                "e": "trade",
                "E": 1700000000000,
                "s": "BTCUSDT",
                "t": 1,
                "p": "-50.0",
                "q": "0.1",
                "T": 1700000000000,
                "m": False,
            },
        }
    )
    ok = await consumer.process_raw_message(bad_payload)

    assert ok is False
    assert len(valid_events) == 0
    assert len(dead_letters) == 1
    assert (
        registry.get_sample_value(
            "events_dropped_total",
            {"service": "processor", "symbol": "BTCUSDT", "reason": "ValidationError"},
        )
        == 1.0
    )
