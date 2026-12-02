"""Unit tests for Bronze Parquet partitioned writer and replay reader."""

from datetime import datetime, timezone
from pathlib import Path

from marketstream.storage.bronze import BronzeParquetReader, BronzeParquetWriter


def test_bronze_parquet_partition_append_and_replay(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path)
    ts = datetime(2026, 12, 2, 10, 30, 0, tzinfo=timezone.utc)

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
