"""Append-only partitioned Parquet writer and replay reader for the Bronze layer."""

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

BRONZE_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("source", pa.string()),
        ("symbol", pa.string()),
        ("stream_type", pa.string()),
        ("event_time_ms", pa.int64()),
        ("ingested_at_utc", pa.string()),
        ("connection_id", pa.string()),
        ("raw_payload", pa.string()),
    ]
)


class BronzeParquetWriter:
    """Writes immutable raw market events to hourly partitioned Parquet files."""

    def __init__(self, base_dir: Path) -> None:
        self.base_dir = Path(base_dir)

    def _partition_dir(self, ts_utc: datetime) -> Path:
        return (
            self.base_dir
            / f"year={ts_utc.strftime('%Y')}"
            / f"month={ts_utc.strftime('%m')}"
            / f"day={ts_utc.strftime('%d')}"
            / f"hour={ts_utc.strftime('%H')}"
        )

    def write_events(
        self,
        envelopes: list[dict[str, Any]],
        partition_time_utc: datetime | None = None,
    ) -> Path:
        """Append a batch of raw envelopes as a new Snappy-compressed Parquet file."""
        if not envelopes:
            raise ValueError("Cannot write empty envelope batch to Bronze")

        ts_utc = partition_time_utc or datetime.now(UTC)
        out_dir = self._partition_dir(ts_utc)
        out_dir.mkdir(parents=True, exist_ok=True)

        rows = {
            "event_id": [],
            "source": [],
            "symbol": [],
            "stream_type": [],
            "event_time_ms": [],
            "ingested_at_utc": [],
            "connection_id": [],
            "raw_payload": [],
        }
        for env in envelopes:
            payload = env.get("payload", {})
            rows["event_id"].append(str(env.get("event_id", uuid.uuid4())))
            rows["source"].append(str(env.get("source", "binance_spot")))
            rows["symbol"].append(str(env.get("symbol", "BTCUSDT")))
            rows["stream_type"].append(str(payload.get("e", env.get("stream_type", "unknown"))))
            rows["event_time_ms"].append(int(payload.get("E", 0)))
            rows["ingested_at_utc"].append(str(env.get("ingested_at_utc", ts_utc.isoformat())))
            rows["connection_id"].append(str(env.get("connection_id", "")))
            rows["raw_payload"].append(json.dumps(payload, separators=(",", ":")))

        table = pa.table(rows, schema=BRONZE_SCHEMA)
        file_path = (
            out_dir / f"events_{ts_utc.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}.parquet"
        )
        pq.write_table(table, file_path, compression="snappy")
        return file_path

    def write_event(self, envelope: dict[str, Any]) -> Path:
        """Convenience wrapper for writing a single raw envelope."""
        return self.write_events([envelope])


class BronzeParquetReader:
    """Reads immutable Bronze Parquet files for deterministic replay."""

    def __init__(self, base_dir: Path) -> None:
        self.base_dir = Path(base_dir)

    def list_files(self) -> list[Path]:
        if not self.base_dir.exists():
            return []
        return sorted(self.base_dir.rglob("*.parquet"))

    def iter_envelopes(self) -> list[dict[str, Any]]:
        """Read all archived Bronze records in chronological file order."""
        envelopes: list[dict[str, Any]] = []
        for parquet_file in self.list_files():
            table = pq.read_table(parquet_file)
            for row in table.to_pylist():
                envelopes.append(
                    {
                        "event_id": row["event_id"],
                        "source": row["source"],
                        "symbol": row["symbol"],
                        "stream_type": row["stream_type"],
                        "ingested_at_utc": row["ingested_at_utc"],
                        "connection_id": row["connection_id"],
                        "payload": json.loads(row["raw_payload"]),
                    }
                )
        return envelopes
