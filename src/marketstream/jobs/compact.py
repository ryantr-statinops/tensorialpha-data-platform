"""Idempotent Bronze Parquet daily compaction job for the MT5 layout."""

import os
import uuid
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from marketstream.storage.bronze import BRONZE_SCHEMA

_GROUP_COLUMNS = ("source", "broker", "symbol", "stream")


def _partition_value(path: Path, key: str) -> str | None:
    prefix = f"{key}="
    for part in path.parts:
        if part.startswith(prefix):
            return part[len(prefix) :]
    return None


def _discover_day_dirs(base_path: Path, target_date: date) -> list[Path]:
    pattern = (
        f"year={target_date.strftime('%Y')}"
        f"/month={target_date.strftime('%m')}"
        f"/day={target_date.strftime('%d')}"
    )
    return sorted(path for path in base_path.glob(f"**/{pattern}") if path.is_dir())


def _group_key_for_file(src: Path) -> tuple[str, ...] | None:
    values = []
    for column in _GROUP_COLUMNS:
        value = _partition_value(src, column)
        if value is None:
            return None
        values.append(value)
    return tuple(values)


def _destination_for_group(
    *,
    base_path: Path,
    output_dir: Path | None,
    target_date: date,
    group_key: tuple[str, ...],
) -> Path:
    filename = f"bronze_{target_date.strftime('%Y%m%d')}.parquet"
    root = Path(output_dir) if output_dir is not None else (base_path / "compacted")
    dest_dir = root
    for column, value in zip(_GROUP_COLUMNS, group_key, strict=True):
        dest_dir = dest_dir / f"{column}={value}"
    return dest_dir / filename


def _write_compacted(rows: list[dict[str, Any]], dest_file: Path) -> Path:
    dest_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_file = dest_file.parent / f".tmp_{dest_file.name}_{uuid.uuid4().hex[:8]}"
    compacted_table = pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA)
    pq.write_table(compacted_table, tmp_file, compression="snappy")
    os.replace(tmp_file, dest_file)
    return dest_file


def compact_bronze_day(
    base_dir: Path,
    target_date: date,
    output_dir: Path | None = None,
    remove_sources: bool = False,
) -> Path | None:
    """Compact MT5 Bronze Parquet files for a UTC date into daily files.

    Files are grouped by (source, broker, symbol, stream) partition values
    and written under ``compacted/`` mirroring that grouping. Rows are
    deduplicated by ``event_id`` and writes are atomic, so repeated runs are
    idempotent. Files outside the MT5 partition layout are skipped.

    Returns the first compacted output in deterministic group order, or
    ``None`` when no MT5-layout files exist for the date.
    """
    base_path = Path(base_dir)
    day_dirs = _discover_day_dirs(base_path, target_date)
    if not day_dirs:
        return None

    grouped_files: dict[tuple[str, ...], list[Path]] = {}
    for day_dir in day_dirs:
        for src in sorted(day_dir.rglob("*.parquet")):
            group_key = _group_key_for_file(src)
            if group_key is None:
                continue
            grouped_files.setdefault(group_key, []).append(src)

    if not grouped_files:
        return None

    outputs: list[Path] = []
    for group_key in sorted(grouped_files):
        source_files = sorted(set(grouped_files[group_key]))
        seen_ids: set[str] = set()
        merged_rows: list[dict[str, Any]] = []
        for src in source_files:
            table = pq.ParquetFile(src).read()
            for row in table.to_pylist():
                event_id = str(row["event_id"])
                if event_id in seen_ids:
                    continue
                seen_ids.add(event_id)
                merged_rows.append(row)

        merged_rows.sort(key=lambda r: (int(r["event_time_ms"]), str(r["event_id"])))
        dest_file = _destination_for_group(
            base_path=base_path,
            output_dir=output_dir,
            target_date=target_date,
            group_key=group_key,
        )
        outputs.append(_write_compacted(merged_rows, dest_file))

        if remove_sources:
            for src in source_files:
                src.unlink(missing_ok=True)

    return outputs[0]
