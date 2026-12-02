"""Unit and chaos tests for Binance ingestion backoff and WebSocket reconnect."""

import json
import random

import pytest
from prometheus_client import CollectorRegistry

from marketstream.ingestion.backoff import ConnectionState, compute_backoff_delay
from marketstream.ingestion.ws_client import BinanceWebSocketClient
from marketstream.observability.metrics import MarketStreamMetrics


def test_compute_backoff_delay_exponential_and_capped() -> None:
    rng = random.Random(42)
    d0 = compute_backoff_delay(
        0, base_seconds=1.0, max_seconds=10.0, jitter_max_seconds=0.5, rng=rng
    )
    d1 = compute_backoff_delay(
        1, base_seconds=1.0, max_seconds=10.0, jitter_max_seconds=0.5, rng=rng
    )
    d5 = compute_backoff_delay(
        5, base_seconds=1.0, max_seconds=10.0, jitter_max_seconds=0.5, rng=rng
    )

    assert 1.0 <= d0 <= 1.5
    assert 2.0 <= d1 <= 2.5
    assert d5 == 10.0


class _FakeWebSocket:
    def __init__(self, messages: list[str], fail_after: bool = False) -> None:
        self._messages = messages
        self._fail_after = fail_after

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def __aiter__(self):
        return self._gen()

    async def _gen(self):
        for msg in self._messages:
            yield msg
        if self._fail_after:
            raise ConnectionResetError("simulated network drop")


@pytest.mark.asyncio
async def test_ws_client_chaos_disconnect_reconnects_and_recovers() -> None:
    received: list[dict] = []
    attempts = 0
    registry = CollectorRegistry()
    metrics = MarketStreamMetrics(registry=registry)

    sample_trade = json.dumps(
        {
            "stream": "btcusdt@trade",
            "data": {
                "e": "trade",
                "E": 1700000000000,
                "s": "BTCUSDT",
                "t": 1,
                "p": "95000.1",
                "q": "0.1",
            },
        }
    )

    client_ref: list[BinanceWebSocketClient] = []

    def fake_connect(url: str, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return _FakeWebSocket([], fail_after=True)

        # Second connection succeeds, delivers one message, then stops client
        async def _stop_soon():
            return None

        return _FakeWebSocket([sample_trade], fail_after=False)

    async def on_message(envelope: dict) -> None:
        received.append(envelope)
        client_ref[0].stop()

    client = BinanceWebSocketClient(
        ws_url="wss://stream.binance.com:9443/ws",
        streams=["btcusdt@trade"],
        on_message=on_message,
        reconnect_base_sec=0.01,
        reconnect_max_sec=0.02,
        metrics=metrics,
        connect_fn=fake_connect,
    )
    client_ref.append(client)

    await client.run()

    assert attempts == 2
    assert len(received) == 1
    assert received[0]["payload"]["p"] == "95000.1"
    assert client.state == ConnectionState.DISCONNECTED
    assert (
        registry.get_sample_value(
            "websocket_reconnects_total",
            {"symbol": "BTCUSDT", "reason": "ConnectionResetError"},
        )
        == 1.0
    )
