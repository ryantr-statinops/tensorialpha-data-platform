"""Integration smoke test for the MT5 Distribution Gateway."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from marketstream.distribution.main import create_app
from marketstream.distribution.ws_gateway import DeltaBroadcaster
from marketstream.storage.bronze import MT5_PARTITION_COLUMNS, BronzeParquetWriter

_INGESTED = datetime(2026, 12, 24, 10, 0, tzinfo=UTC)


@pytest.mark.integration
def test_gateway_smoke_serves_bronze_and_registers_ws_clients(tmp_path: Path) -> None:
    writer = BronzeParquetWriter(tmp_path, partition_columns=MT5_PARTITION_COLUMNS)
    written = writer.write_mt5_envelope(
        {
            "event_id": "evt-smoke-1",
            "source": "mt5",
            "symbol": "XAUUSD",
            "stream_type": "tick",
            "ingested_at_utc": _INGESTED.isoformat(),
            "connection_id": "mt5-connector",
            "payload": {
                "broker": "mt5",
                "symbol": "XAUUSD",
                "time_msc": 1_700_000_000_000,
                "bid": "2000.10",
                "ask": "2000.30",
                "received_at_utc": _INGESTED.isoformat(),
            },
        }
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

    with client.websocket_connect("/ws/stream?streams=ticks,bars") as ws:
        assert broadcaster.client_count == 1
        ws.send_text("ping")
    assert broadcaster.client_count == 0
