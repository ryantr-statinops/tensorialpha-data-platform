"""Idempotent Bronze Parquet daily compaction job."""

import os
import uuid
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from marketstream.storage.bronze import BRONZE_SCHEMA

_LEGACY_LAYOUT_COLUMNS = ("year", "month", "day", "hour")
_MT5_GROUP_COLUMNS = ("source", "broker", "symbol", "stream")


def _partition_value(path: Path, key: str) -> str | None:
    prefix = f"{key}="
    for part in path.parts:
        if part.startswith(prefix):
            return part[len(prefix) :]
    return None


def _is_legacy_day_dir(day_dir: Path, base_path: Path) -> bool:
    try:
        relative = day_dir.relative_to(base_path)
    except ValueError:
        return False
    parts = relative.parts
    return len(parts) == 3 and all(
        part.startswith(f"{name}=")
        for part, name in zip(parts, ("year", "month", "day"), strict=True)
    )


def _discover_day_dirs(base_path: Path, target_date: date) -> list[Path]:
    year = target_date.strftime("%Y")
    month = target_date.strftime("%m")
    day = target_date.strftime("%d")
    pattern = f"year={year}/month={month}/day={day}"
    day_dirs = {path for path in base_path.glob(f"**/{pattern}") if path.is_dir()}
    legacy = base_path / f"year={year}" / f"month={month}" / f"day={day}"
    if legacy.is_dir():
        day_dirs.add(legacy)
    return sorted(day_dirs)


def _group_key_for_file(src: Path, day_dir: Path, base_path: Path) -> tuple[str, ...]:
    if _is_legacy_day_dir(day_dir, base_path):
        return ("legacy",)
    values = []
    for column in _MT5_GROUP_COLUMNS:
        value = _partition_value(src, column)
        if value is None:
            return ("legacy",)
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
    if group_key == ("legacy",):
        dest_dir = Path(output_dir) if output_dir is not None else (base_path / "compacted")
        return dest_dir / filename
    root = Path(output_dir) if output_dir is not None else (base_path / "compacted")
    dest_dir = root
    for column, value in zip(_MT5_GROUP_COLUMNS, group_key, strict=True):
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
    """Compact all Bronze Parquet files for a UTC date into deterministic daily files.

    Supports both legacy Binance layout (``year/month/day/hour``) and MT5
    multi-symbol layout (``source/broker/symbol/stream/year/month/day/hour``).
    Rows are deduplicated by ``event_id`` and writes are atomic, so repeated runs
    are idempotent.
    """
    base_path = Path(base_dir)
    day_dirs = _discover_day_dirs(base_path, target_date)
    if not day_dirs:
        return None

    grouped_files: dict[tuple[str, ...], list[Path]] = {}
    for day_dir in day_dirs:
        for src in sorted(day_dir.rglob("*.parquet")):
            group_key = _group_key_for_file(src, day_dir, base_path)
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

    legacy_outputs = [
        path for key, path in zip(sorted(grouped_files), outputs, strict=True) if key == ("legacy",)
    ]
    if len(outputs) == 1:
        return outputs[0]
    if len(legacy_outputs) == 1:
        return legacy_outputs[0]
    return outputs[0]
