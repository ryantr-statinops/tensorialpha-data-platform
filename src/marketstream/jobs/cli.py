"""Command-line entrypoints for MarketStream maintenance jobs."""

import argparse
import asyncio
import json
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from marketstream.config import load_settings
from marketstream.ingestion.rest_client import BinanceRestClient
from marketstream.jobs.backfill import backfill_missing_klines
from marketstream.jobs.compact import compact_bronze_day
from marketstream.storage.timescale import TimescaleWriter


def _parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must use YYYY-MM-DD format") from exc


def _parse_utc_datetime(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("datetime must use ISO-8601 format") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser for ``marketstream-jobs``."""
    parser = argparse.ArgumentParser(
        prog="marketstream-jobs",
        description="Run idempotent MarketStream batch maintenance jobs.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    compact = subparsers.add_parser(
        "compact",
        help="Compact hourly Bronze Parquet files for a UTC date into one daily file.",
    )
    compact.add_argument("--date", type=_parse_date, required=True, help="UTC date (YYYY-MM-DD)")
    compact.add_argument("--bronze-dir", type=Path, default=None)
    compact.add_argument("--output-dir", type=Path, default=None)
    compact.add_argument("--remove-sources", action="store_true")
    compact.add_argument("--config", type=Path, default=None)

    backfill = subparsers.add_parser(
        "backfill",
        help="Detect and backfill missing 1m klines in TimescaleDB via Binance REST.",
    )
    backfill.add_argument("--symbol", default=None)
    backfill.add_argument("--start", type=_parse_utc_datetime, required=True)
    backfill.add_argument("--end", type=_parse_utc_datetime, required=True)
    backfill.add_argument("--interval", default="1m")
    backfill.add_argument("--dsn", default=None)
    backfill.add_argument("--config", type=Path, default=None)

    return parser


def _run_compact(args: argparse.Namespace) -> dict[str, Any]:
    settings = load_settings(args.config)
    bronze_dir = args.bronze_dir or settings.storage.bronze_dir
    output = compact_bronze_day(
        base_dir=bronze_dir,
        target_date=args.date,
        output_dir=args.output_dir,
        remove_sources=args.remove_sources,
    )
    return {
        "job": "compact_bronze_day",
        "date": args.date.isoformat(),
        "output": str(output) if output is not None else None,
    }


async def _run_backfill(args: argparse.Namespace) -> dict[str, Any]:
    settings = load_settings(args.config)
    dsn = args.dsn or settings.storage.timescaledb_dsn
    writer = TimescaleWriter(dsn)
    await writer.connect()
    try:
        rest_client = BinanceRestClient(base_url=settings.binance.rest_url)
        repaired = await backfill_missing_klines(
            writer=writer,
            rest_client=rest_client,
            symbol=args.symbol or settings.app.symbol,
            start_utc=args.start,
            end_utc=args.end,
            interval=args.interval,
        )
    finally:
        await writer.close()
    return {
        "job": "backfill_missing_klines",
        "symbol": (args.symbol or settings.app.symbol).upper(),
        "repaired": repaired,
    }


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning a process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "compact":
        result = _run_compact(args)
    else:
        result = asyncio.run(_run_backfill(args))
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
