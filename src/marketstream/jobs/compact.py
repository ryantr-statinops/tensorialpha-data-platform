"""Idempotent Bronze Parquet daily compaction job."""

import os
import uuid
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from marketstream.storage.bronze import BRONZE_SCHEMA


def compact_bronze_day(
    base_dir: Path,
    target_date: date,
    output_dir: Path | None = None,
    remove_sources: bool = False,
) -> Path | None:
    """Compact all hourly Bronze Parquet files for a UTC date into one daily file.

    Deduplicates rows by ``event_id`` and writes atomically so repeated runs
    produce an identical output file.
    """
    base_path = Path(base_dir)
    day_dir = (
        base_path
        / f"year={target_date.strftime('%Y')}"
        / f"month={target_date.strftime('%m')}"
        / f"day={target_date.strftime('%d')}"
    )
    if not day_dir.exists():
        return None

    source_files = sorted(day_dir.rglob("*.parquet"))
    if not source_files:
        return None

    seen_ids: set[str] = set()
    merged_rows: list[dict] = []
    for src in source_files:
        table = pq.read_table(src)
        for row in table.to_pylist():
            event_id = str(row["event_id"])
            if event_id in seen_ids:
                continue
            seen_ids.add(event_id)
            merged_rows.append(row)

    merged_rows.sort(key=lambda r: (int(r["event_time_ms"]), str(r["event_id"])))

    dest_dir = Path(output_dir) if output_dir is not None else (base_path / "compacted")
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_file = dest_dir / f"bronze_{target_date.strftime('%Y%m%d')}.parquet"
    tmp_file = dest_dir / f".tmp_{dest_file.name}_{uuid.uuid4().hex[:8]}"

    compacted_table = pa.Table.from_pylist(merged_rows, schema=BRONZE_SCHEMA)
    pq.write_table(compacted_table, tmp_file, compression="snappy")
    os.replace(tmp_file, dest_file)

    if remove_sources:
        for src in source_files:
            src.unlink(missing_ok=True)

    return dest_file
