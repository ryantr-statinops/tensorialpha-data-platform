"""Unit tests for the Bronze Parquet listing and range-serving API."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from marketstream.distribution.main import create_app
from marketstream.storage.bronze import BronzeParquetWriter


@pytest.mark.unit
def test_parquet_api_lists_serves_and_supports_range_requests(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path)
    written = writer.write_events(
        [
            {
                "event_id": "evt-1",
                "source": "binance_spot",
                "symbol": "BTCUSDT",
                "stream_type": "trade",
                "ingested_at_utc": "2026-12-04T00:00:00+00:00",
                "connection_id": "conn-1",
                "payload": {"e": "trade", "E": 1000, "p": "95000.00"},
            }
        ],
        partition_time_utc=datetime(2026, 12, 4, 1, 0, tzinfo=UTC),
    )

    client = TestClient(create_app(bronze_dir=tmp_path))

    health_resp = client.get("/health")
    assert health_resp.status_code == 200
    assert health_resp.json() == {"status": "ok"}

    list_resp = client.get("/parquet/files")
    assert list_resp.status_code == 200
    files = list_resp.json()["files"]
    assert len(files) == 1
    rel_path = files[0]["path"]
    assert files[0]["size_bytes"] == written.stat().st_size

    # Full download
    dl_resp = client.get(f"/parquet/files/{rel_path}")
    assert dl_resp.status_code == 200
    assert dl_resp.content.startswith(b"PAR1")

    # HTTP Range request (first 4 bytes magic header)
    range_resp = client.get(f"/parquet/files/{rel_path}", headers={"Range": "bytes=0-3"})
    assert range_resp.status_code == 206
    assert range_resp.content == b"PAR1"


@pytest.mark.unit
def test_parquet_api_blocks_path_traversal_and_missing_files(tmp_path: Path) -> None:
    client = TestClient(create_app(bronze_dir=tmp_path))
    assert client.get("/parquet/files/../../etc/passwd").status_code in (400, 404)
    assert client.get("/parquet/files/nonexistent.parquet").status_code == 404


@pytest.mark.unit
def test_parquet_api_rejects_non_parquet_suffix(tmp_path: Path) -> None:
    (tmp_path / "notes.txt").write_text("not parquet", encoding="utf-8")
    client = TestClient(create_app(bronze_dir=tmp_path))
    resp = client.get("/parquet/files/notes.txt")
    assert resp.status_code == 400
    assert resp.json()["detail"] == "Only .parquet files are served"
