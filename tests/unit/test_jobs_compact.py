"""Unit tests for the idempotent Bronze Parquet compaction job."""

from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from marketstream.jobs.compact import compact_bronze_day
from marketstream.storage.bronze import MT5_PARTITION_COLUMNS, BronzeParquetWriter


def _sample_envelope(event_id: str, event_time_ms: int) -> dict:
    return {
        "event_id": event_id,
        "source": "mt5",
        "symbol": "XAUUSD",
        "stream_type": "tick",
        "ingested_at_utc": "2026-12-04T00:00:00+00:00",
        "connection_id": "conn-1",
        "payload": {"e": "tick", "E": event_time_ms, "bid": "2000.10"},
    }


@pytest.mark.unit
def test_compact_bronze_day_merges_deduplicates_and_is_idempotent(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path, partition_columns=MT5_PARTITION_COLUMNS)
    h1 = datetime(2026, 12, 4, 1, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 4, 2, 0, tzinfo=UTC)
    partition_values = {
        "source": "mt5",
        "broker": "mt5",
        "symbol": "XAUUSD",
        "stream": "tick",
    }

    writer.write_events(
        [_sample_envelope("evt-2", 2000), _sample_envelope("evt-1", 1000)],
        partition_time_utc=h1,
        partition_values=partition_values,
    )
    writer.write_events(
        [_sample_envelope("evt-1", 1000), _sample_envelope("evt-3", 3000)],
        partition_time_utc=h2,
        partition_values=partition_values,
    )

    out_1 = compact_bronze_day(tmp_path, date(2026, 12, 4))
    assert out_1 is not None
    assert out_1.exists()
    rows_1 = pq.ParquetFile(out_1).read().to_pylist()
    assert [r["event_id"] for r in rows_1] == ["evt-1", "evt-2", "evt-3"]

    # Re-running produces identical deduplicated output
    out_2 = compact_bronze_day(tmp_path, date(2026, 12, 4))
    assert out_2 == out_1
    rows_2 = pq.ParquetFile(out_2).read().to_pylist()
    assert [r["event_id"] for r in rows_2] == ["evt-1", "evt-2", "evt-3"]


@pytest.mark.unit
def test_compact_bronze_day_returns_none_for_missing_date(tmp_path: Path) -> None:
    assert compact_bronze_day(tmp_path, date(2026, 12, 5)) is None


@pytest.mark.unit
def test_compact_bronze_day_compacts_mt5_multi_symbol_partitions(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path, partition_columns=MT5_PARTITION_COLUMNS)
    day = datetime(2026, 12, 4, 1, 0, tzinfo=UTC)

    env_xau = {
        "event_id": "mt5-xau-1",
        "source": "mt5",
        "symbol": "XAUUSD",
        "ingested_at_utc": "2026-12-04T01:00:00+00:00",
        "payload": {
            "broker": "mt5",
            "symbol": "XAUUSD",
            "time_msc": int(day.timestamp() * 1000),
            "bid": "2000.10",
            "ask": "2000.30",
            "received_at_utc": "2026-12-04T01:00:00+00:00",
        },
    }
    env_eur = {
        "event_id": "mt5-eur-1",
        "source": "mt5",
        "symbol": "EURUSD",
        "ingested_at_utc": "2026-12-04T01:00:00+00:00",
        "payload": {
            "broker": "mt5",
            "symbol": "EURUSD",
            "time_msc": int(day.timestamp() * 1000) + 1000,
            "bid": "1.1000",
            "ask": "1.1002",
            "received_at_utc": "2026-12-04T01:00:00+00:00",
        },
    }
    # duplicate event_id in a different file should be deduped
    env_xau_dup = dict(env_xau)

    writer.write_mt5_envelope(env_xau)
    writer.write_mt5_envelope(env_eur)
    writer.write_mt5_envelope(env_xau_dup)

    out = compact_bronze_day(tmp_path, date(2026, 12, 4))
    assert out is not None
    assert out.exists()

    compacted_files = sorted((tmp_path / "compacted").rglob("*.parquet"))
    assert len(compacted_files) == 2
    names = [str(p.relative_to(tmp_path / "compacted")) for p in compacted_files]
    assert any("symbol=XAUUSD" in n and "stream=tick" in n for n in names)
    assert any("symbol=EURUSD" in n and "stream=tick" in n for n in names)

    rows = []
    for p in compacted_files:
        rows.extend(pq.ParquetFile(p).read().to_pylist())
    assert sorted([r["event_id"] for r in rows]) == ["mt5-eur-1", "mt5-xau-1"]

    out2 = compact_bronze_day(tmp_path, date(2026, 12, 4))
    assert out2 is not None
    rows2 = []
    for p in sorted((tmp_path / "compacted").rglob("*.parquet")):
        rows2.extend(pq.ParquetFile(p).read().to_pylist())
    assert sorted([r["event_id"] for r in rows2]) == ["mt5-eur-1", "mt5-xau-1"]
