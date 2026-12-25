"""Append-only partitioned Parquet writer and replay reader for the Bronze layer."""

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from marketstream.contracts.mt5 import TickContract, validate_mt5_event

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


_TIME_PARTITION_FIELDS = ("year", "month", "day", "hour")
_CONTEXT_PARTITION_FIELDS = ("source", "broker", "symbol", "stream", "stream_type")
PARTITION_FIELDS = frozenset(_TIME_PARTITION_FIELDS + _CONTEXT_PARTITION_FIELDS)
MT5_PARTITION_COLUMNS = (
    "source",
    "broker",
    "symbol",
    "stream",
    "year",
    "month",
    "day",
    "hour",
)


class BronzeParquetWriter:
    """Writes immutable raw market events to partitioned Parquet files."""

    def __init__(
        self,
        base_dir: Path,
        partition_columns: tuple[str, ...] = _TIME_PARTITION_FIELDS,
    ) -> None:
        unknown = [col for col in partition_columns if col not in PARTITION_FIELDS]
        if unknown:
            raise ValueError(f"Unsupported Bronze partition columns: {unknown}")
        if not partition_columns:
            raise ValueError("partition_columns must not be empty")
        self.base_dir = Path(base_dir)
        self.partition_columns = tuple(partition_columns)

    def _partition_dir(
        self,
        ts_utc: datetime,
        values: dict[str, Any] | None = None,
    ) -> Path:
        context = values or {}
        path = self.base_dir
        for column in self.partition_columns:
            if column == "year":
                value = ts_utc.strftime("%Y")
            elif column == "month":
                value = ts_utc.strftime("%m")
            elif column == "day":
                value = ts_utc.strftime("%d")
            elif column == "hour":
                value = ts_utc.strftime("%H")
            elif column == "stream":
                value = context.get("stream", context.get("stream_type", "unknown"))
            else:
                value = context.get(column, "unknown")
            safe_value = str(value).replace("/", "_").replace("\\", "_")
            path = path / f"{column}={safe_value}"
        return path

    def write_events(
        self,
        envelopes: list[dict[str, Any]],
        partition_time_utc: datetime | None = None,
        partition_values: dict[str, Any] | None = None,
    ) -> Path:
        """Append a batch of raw envelopes as a new Snappy-compressed Parquet file."""
        if not envelopes:
            raise ValueError("Cannot write empty envelope batch to Bronze")

        ts_utc = partition_time_utc or datetime.now(UTC)
        rows: dict[str, list[Any]] = {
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
            rows["source"].append(str(env.get("source", "unknown")))
            rows["symbol"].append(str(env.get("symbol") or payload.get("symbol", "UNKNOWN")))
            rows["stream_type"].append(str(payload.get("e", env.get("stream_type", "unknown"))))
            rows["event_time_ms"].append(int(payload.get("E", 0)))
            rows["ingested_at_utc"].append(str(env.get("ingested_at_utc", ts_utc.isoformat())))
            rows["connection_id"].append(str(env.get("connection_id", "")))
            rows["raw_payload"].append(json.dumps(payload, separators=(",", ":")))

        return self._write_rows(rows, ts_utc, partition_values)

    def _write_rows(
        self,
        rows: dict[str, list[Any]],
        ts_utc: datetime,
        partition_values: dict[str, Any] | None = None,
    ) -> Path:
        out_dir = self._partition_dir(ts_utc, partition_values)
        out_dir.mkdir(parents=True, exist_ok=True)
        table = pa.table(rows, schema=BRONZE_SCHEMA)
        file_path = (
            out_dir / f"events_{ts_utc.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}.parquet"
        )
        pq.write_table(table, file_path, compression="snappy")
        return file_path

    def write_mt5_envelope(
        self,
        envelope: dict[str, Any],
        partition_time_utc: datetime | None = None,
    ) -> Path:
        """Append one validated MT5 tick or bar envelope to Bronze."""
        contract = validate_mt5_event(envelope)
        payload = envelope.get("payload", envelope)
        if not isinstance(payload, dict):
            payload = dict(payload)
        if isinstance(contract, TickContract):
            stream_type = "tick"
            event_time_ms = contract.time_msc
        else:
            stream_type = "bar"
            event_time_ms = contract.open_time_ms

        ts_utc = partition_time_utc or datetime.fromtimestamp(event_time_ms / 1000, tz=UTC)
        partition_values = {
            "source": str(envelope.get("source", "mt5")),
            "broker": contract.broker,
            "symbol": contract.symbol,
            "stream": stream_type,
            "stream_type": stream_type,
        }
        rows: dict[str, list[Any]] = {
            "event_id": [str(envelope.get("event_id", uuid.uuid4()))],
            "source": [str(envelope.get("source", "mt5"))],
            "symbol": [contract.symbol],
            "stream_type": [stream_type],
            "event_time_ms": [int(event_time_ms)],
            "ingested_at_utc": [str(envelope.get("ingested_at_utc", ts_utc.isoformat()))],
            "connection_id": [str(envelope.get("connection_id", ""))],
            "raw_payload": [json.dumps(payload, separators=(",", ":"), default=str)],
        }
        return self._write_rows(rows, ts_utc, partition_values)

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
            table = pq.ParquetFile(parquet_file).read()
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
