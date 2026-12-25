"""Unit tests for the WebSocket delta broadcaster."""

import json
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from marketstream.distribution.ws_gateway import (
    DeltaBroadcaster,
    Mt5GatewayConsumer,
    create_ws_router,
    extract_delta_message,
)


@pytest.mark.unit
async def test_delta_broadcaster_all_stream_receives_every_message() -> None:
    broadcaster = DeltaBroadcaster()
    ws_all = AsyncMock()
    ws_ticks = AsyncMock()
    await broadcaster.connect(ws_all, {"all"})
    await broadcaster.connect(ws_ticks, {"ticks"})

    delivered = await broadcaster.broadcast(
        {"stream": "bars", "payload": {"close_price": "2000.50"}}
    )
    assert delivered == 1
    ws_all.send_text.assert_awaited_once()
    ws_ticks.send_text.assert_not_awaited()


@pytest.mark.unit
def test_extract_delta_message_maps_mt5_tick_and_bar_topics() -> None:
    tick = extract_delta_message(
        "market.xauusd.ticks",
        {
            "symbol": "xauusd",
            "event_id": "tick-1",
            "payload": {"symbol": "XAUUSD", "bid": "2000.10", "ask": "2000.30"},
        },
    )
    assert tick["stream"] == "ticks"
    assert tick["symbol"] == "XAUUSD"
    assert tick["payload"]["bid"] == "2000.10"

    bar = extract_delta_message(
        "market.eurusd.bars",
        {
            "event_id": "bar-1",
            "payload": {"symbol": "EURUSD", "timeframe": "M5", "close_price": "1.1005"},
        },
    )
    assert bar["stream"] == "bars"
    assert bar["symbol"] == "EURUSD"


@pytest.mark.unit
async def test_mt5_gateway_consumer_broadcasts_tick_and_bar_messages() -> None:
    broadcaster = DeltaBroadcaster()
    ws_tick = AsyncMock()
    ws_bar = AsyncMock()
    await broadcaster.connect(ws_tick, {"ticks"})
    await broadcaster.connect(ws_bar, {"bars"})
    consumer = Mt5GatewayConsumer(
        bootstrap_servers="unused:9092",
        topics=["market.xauusd.ticks", "market.xauusd.bars"],
        broadcaster=broadcaster,
    )

    delivered_tick = await consumer.process_message(
        "market.xauusd.ticks",
        json.dumps(
            {
                "event_id": "tick-1",
                "symbol": "XAUUSD",
                "payload": {"bid": "2000.10", "ask": "2000.30"},
            }
        ).encode("utf-8"),
    )
    delivered_bar = await consumer.process_message(
        "market.xauusd.bars",
        json.dumps(
            {
                "event_id": "bar-1",
                "symbol": "XAUUSD",
                "payload": {"close_price": "2000.50"},
            }
        ),
    )

    assert delivered_tick == 1
    assert delivered_bar == 1
    sent_tick = json.loads(ws_tick.send_text.await_args.args[0])
    sent_bar = json.loads(ws_bar.send_text.await_args.args[0])
    assert sent_tick["stream"] == "ticks"
    assert sent_tick["payload"]["bid"] == "2000.10"
    assert sent_bar["stream"] == "bars"
    assert sent_bar["payload"]["close_price"] == "2000.50"


@pytest.mark.unit
def test_ws_stream_endpoint_accepts_mt5_ticks_and_bars_subscription() -> None:
    broadcaster = DeltaBroadcaster()
    app = FastAPI()
    app.include_router(create_ws_router(broadcaster))
    client = TestClient(app)

    with client.websocket_connect("/ws/stream?streams=ticks,bars") as ws:
        assert broadcaster.client_count == 1
        ws.send_text("ping")
    assert broadcaster.client_count == 0
