"""Unit tests for Bronze Parquet partitioned writer and replay reader."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from marketstream.storage.bronze import (
    MT5_PARTITION_COLUMNS,
    BronzeParquetReader,
    BronzeParquetWriter,
)


def test_bronze_parquet_partition_append_and_replay(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path)
    ts = datetime(2026, 12, 2, 10, 30, 0, tzinfo=UTC)

    env1 = {
        "event_id": "e1",
        "source": "binance_spot",
        "symbol": "BTCUSDT",
        "ingested_at_utc": ts.isoformat(),
        "connection_id": "conn-1",
        "payload": {"e": "trade", "E": 1700000000100, "s": "BTCUSDT", "t": 1, "p": "95000.0"},
    }
    env2 = {
        "event_id": "e2",
        "source": "binance_spot",
        "symbol": "BTCUSDT",
        "ingested_at_utc": ts.isoformat(),
        "connection_id": "conn-1",
        "payload": {"e": "trade", "E": 1700000000200, "s": "BTCUSDT", "t": 2, "p": "95001.0"},
    }

    p1 = writer.write_events([env1], partition_time_utc=ts)
    p2 = writer.write_events([env2], partition_time_utc=ts)

    assert p1 != p2
    assert "year=2026/month=12/day=02/hour=10" in str(p1)

    reader = BronzeParquetReader(tmp_path)
    replayed = reader.iter_envelopes()
    assert len(replayed) == 2
    assert {r["event_id"] for r in replayed} == {"e1", "e2"}
    assert replayed[0]["payload"]["p"] in {"95000.0", "95001.0"}


def test_bronze_configurable_layout_partitions_by_source_broker_symbol_stream(
    tmp_path: Path,
) -> None:
    writer = BronzeParquetWriter(
        tmp_path,
        partition_columns=(
            "source",
            "broker",
            "symbol",
            "stream",
            "year",
            "month",
            "day",
            "hour",
        ),
    )
    ts = datetime(2026, 12, 24, 10, 15, 0, tzinfo=UTC)
    envelope = {
        "event_id": "e1",
        "source": "mt5",
        "symbol": "XAUUSD",
        "ingested_at_utc": ts.isoformat(),
        "connection_id": "conn-1",
        "payload": {"e": "x"},
    }

    path = writer.write_events(
        [envelope],
        partition_time_utc=ts,
        partition_values={
            "source": "mt5",
            "broker": "demobroker",
            "symbol": "XAUUSD",
            "stream": "tick",
        },
    )

    expected = (
        tmp_path
        / "source=mt5"
        / "broker=demobroker"
        / "symbol=XAUUSD"
        / "stream=tick"
        / "year=2026"
        / "month=12"
        / "day=24"
        / "hour=10"
    )
    assert path.parent == expected
    assert len(BronzeParquetReader(tmp_path).iter_envelopes()) == 1


def test_bronze_rejects_unknown_partition_columns(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Unsupported Bronze partition columns"):
        BronzeParquetWriter(tmp_path, partition_columns=("year", "region"))


def test_bronze_mt5_tick_and_bar_roundtrip(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path, partition_columns=MT5_PARTITION_COLUMNS)
    tick_ts = datetime(2026, 12, 24, 10, 0, 0, tzinfo=UTC)
    tick = {
        "event_id": "mt5-tick-1",
        "source": "mt5",
        "symbol": "XAUUSD",
        "ingested_at_utc": tick_ts.isoformat(),
        "connection_id": "conn-mt5",
        "stream_type": "tick",
        "payload": {
            "broker": "demobroker",
            "symbol": "xauusd",
            "time_msc": 1_700_000_000_000,
            "bid": "2000.10",
            "ask": "2000.30",
            "received_at_utc": tick_ts.isoformat(),
        },
    }
    bar_ts = datetime(2026, 12, 24, 10, 5, 0, tzinfo=UTC)
    bar = {
        "event_id": "mt5-bar-1",
        "source": "mt5",
        "symbol": "EURUSD",
        "ingested_at_utc": bar_ts.isoformat(),
        "connection_id": "conn-mt5",
        "stream_type": "bar",
        "payload": {
            "broker": "demobroker",
            "symbol": "EURUSD",
            "timeframe": "M5",
            "open_time_ms": 1_700_000_300_000,
            "close_time_ms": 1_700_000_600_000,
            "open_price": "1.10000",
            "high_price": "1.10100",
            "low_price": "1.09900",
            "close_price": "1.10050",
            "tick_volume": 10,
            "received_at_utc": bar_ts.isoformat(),
        },
    }

    tick_path = writer.write_mt5_envelope(tick)
    bar_path = writer.write_mt5_envelope(bar)

    assert "source=mt5/broker=demobroker/symbol=XAUUSD/stream=tick" in str(tick_path)
    assert "source=mt5/broker=demobroker/symbol=EURUSD/stream=bar" in str(bar_path)

    replayed = BronzeParquetReader(tmp_path).iter_envelopes()
    by_id = {env["event_id"]: env for env in replayed}
    assert set(by_id) == {"mt5-tick-1", "mt5-bar-1"}
    assert by_id["mt5-tick-1"]["payload"]["bid"] == "2000.10"
    assert by_id["mt5-bar-1"]["payload"]["timeframe"] == "M5"
