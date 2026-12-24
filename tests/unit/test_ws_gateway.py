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
def test_extract_delta_message_maps_topic_to_stream() -> None:
    msg = extract_delta_message(
        "market.btcusdt.depth-diffs",
        {"symbol": "BTCUSDT", "event_id": "e-1", "payload": {"U": 10, "u": 11}},
    )
    assert msg == {
        "stream": "depth-diffs",
        "symbol": "BTCUSDT",
        "event_id": "e-1",
        "payload": {"U": 10, "u": 11},
    }


@pytest.mark.unit
async def test_delta_broadcaster_filters_by_stream_and_cleans_dead_clients() -> None:
    broadcaster = DeltaBroadcaster()
    ws_trades = AsyncMock()
    ws_dead = AsyncMock()
    ws_dead.send_text.side_effect = RuntimeError("broken pipe")

    await broadcaster.connect(ws_trades, {"trades"})
    await broadcaster.connect(ws_dead, {"depth-diffs"})
    assert broadcaster.client_count == 2

    delivered_trades = await broadcaster.broadcast({"stream": "trades", "payload": {"p": "95000"}})
    assert delivered_trades == 1
    ws_trades.send_text.assert_awaited_once()

    delivered_depth = await broadcaster.broadcast({"stream": "depth-diffs", "payload": {"u": 1}})
    assert delivered_depth == 0
    assert broadcaster.client_count == 1


@pytest.mark.unit
def test_extract_delta_message_maps_kline_topic_and_unknown_suffix() -> None:
    kline = extract_delta_message(
        "market.btcusdt.klines",
        {"symbol": "BTCUSDT", "event_id": "k-1", "payload": {"e": "kline"}},
    )
    assert kline["stream"] == "klines"

    unknown = extract_delta_message(
        "market.btcusdt.custom",
        {"event_id": "c-1", "payload": {}},
    )
    assert unknown == {
        "stream": "custom",
        "symbol": "BTCUSDT",
        "event_id": "c-1",
        "payload": {},
    }


@pytest.mark.unit
async def test_delta_broadcaster_all_stream_receives_every_message() -> None:
    broadcaster = DeltaBroadcaster()
    ws_all = AsyncMock()
    ws_trades = AsyncMock()
    await broadcaster.connect(ws_all, {"all"})
    await broadcaster.connect(ws_trades, {"trades"})

    delivered = await broadcaster.broadcast({"stream": "depth-diffs", "payload": {"u": 2}})
    assert delivered == 1
    ws_all.send_text.assert_awaited_once()
    ws_trades.send_text.assert_not_awaited()


@pytest.mark.unit
def test_ws_stream_endpoint_accepts_connection() -> None:
    broadcaster = DeltaBroadcaster()
    app = FastAPI()
    app.include_router(create_ws_router(broadcaster))
    client = TestClient(app)

    with client.websocket_connect("/ws/stream?streams=trades") as ws:
        assert broadcaster.client_count == 1
        ws.send_text("ping")
    assert broadcaster.client_count == 0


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
