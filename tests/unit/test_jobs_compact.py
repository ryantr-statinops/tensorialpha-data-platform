"""Unit tests for the idempotent Bronze Parquet compaction job."""

from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from marketstream.jobs.compact import compact_bronze_day
from marketstream.storage.bronze import BronzeParquetWriter


def _sample_envelope(event_id: str, event_time_ms: int) -> dict:
    return {
        "event_id": event_id,
        "source": "binance_spot",
        "symbol": "BTCUSDT",
        "stream_type": "trade",
        "ingested_at_utc": "2026-12-04T00:00:00+00:00",
        "connection_id": "conn-1",
        "payload": {"e": "trade", "E": event_time_ms, "p": "95000.00"},
    }


@pytest.mark.unit
def test_compact_bronze_day_merges_deduplicates_and_is_idempotent(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path)
    h1 = datetime(2026, 12, 4, 1, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 4, 2, 0, tzinfo=UTC)

    writer.write_events(
        [_sample_envelope("evt-2", 2000), _sample_envelope("evt-1", 1000)],
        partition_time_utc=h1,
    )
    writer.write_events(
        [_sample_envelope("evt-1", 1000), _sample_envelope("evt-3", 3000)],
        partition_time_utc=h2,
    )

    out_1 = compact_bronze_day(tmp_path, date(2026, 12, 4))
    assert out_1 is not None
    assert out_1.exists()
    rows_1 = pq.read_table(out_1).to_pylist()
    assert [r["event_id"] for r in rows_1] == ["evt-1", "evt-2", "evt-3"]

    # Re-running produces identical deduplicated output
    out_2 = compact_bronze_day(tmp_path, date(2026, 12, 4))
    assert out_2 == out_1
    rows_2 = pq.read_table(out_2).to_pylist()
    assert [r["event_id"] for r in rows_2] == ["evt-1", "evt-2", "evt-3"]


@pytest.mark.unit
def test_compact_bronze_day_returns_none_for_missing_date(tmp_path: Path) -> None:
    assert compact_bronze_day(tmp_path, date(2026, 12, 5)) is None
