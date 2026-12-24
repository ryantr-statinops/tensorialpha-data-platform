"""Unit tests for Bronze Parquet partitioned writer and replay reader."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from marketstream.storage.bronze import BronzeParquetReader, BronzeParquetWriter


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
