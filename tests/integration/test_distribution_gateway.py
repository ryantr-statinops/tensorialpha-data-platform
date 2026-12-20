"""Integration smoke test for the Thin-Server Distribution Gateway."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from marketstream.distribution.main import create_app
from marketstream.distribution.ws_gateway import DeltaBroadcaster
from marketstream.storage.bronze import BronzeParquetWriter


@pytest.mark.integration
def test_gateway_smoke_serves_bronze_and_registers_ws_clients(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path)
    written = writer.write_events(
        [
            {
                "event_id": "evt-smoke-1",
                "source": "binance_spot",
                "symbol": "BTCUSDT",
                "stream_type": "trade",
                "ingested_at_utc": "2026-12-20T00:00:00+00:00",
                "connection_id": "conn-1",
                "payload": {"e": "trade", "E": 1000, "p": "95000.00"},
            }
        ],
        partition_time_utc=datetime(2026, 12, 20, 1, 0, tzinfo=UTC),
    )

    broadcaster = DeltaBroadcaster()
    client = TestClient(create_app(bronze_dir=tmp_path, broadcaster=broadcaster))

    assert client.get("/health").json() == {"status": "ok"}

    listed = client.get("/parquet/files").json()["files"]
    assert len(listed) == 1
    rel_path = listed[0]["path"]
    assert listed[0]["size_bytes"] == written.stat().st_size

    first_bytes = client.get(
        f"/parquet/files/{rel_path}",
        headers={"Range": "bytes=0-3"},
    )
    assert first_bytes.status_code == 206
    assert first_bytes.content == b"PAR1"

    with client.websocket_connect("/ws/stream?streams=trades,depth-diffs") as ws:
        assert broadcaster.client_count == 1
        ws.send_text("ping")
    assert broadcaster.client_count == 0
