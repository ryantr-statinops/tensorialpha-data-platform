"""Command-line entrypoints for MarketStream maintenance jobs."""

import argparse
import asyncio
import json
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from marketstream.config import load_settings
from marketstream.contracts.mt5 import Timeframe
from marketstream.ingestion.mt5_rpc_client import Mt5RpcClient
from marketstream.ingestion.rest_client import BinanceRestClient
from marketstream.jobs.backfill import backfill_missing_klines
from marketstream.jobs.backfill_mt5 import (
    DEFAULT_CHUNK_LIMIT,
    backfill_mt5_bars,
    backfill_mt5_ticks,
)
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

    backfill_mt5 = subparsers.add_parser(
        "backfill-mt5",
        help="Backfill missing MT5 bars or ticks into TimescaleDB idempotently.",
    )
    backfill_mt5.add_argument("--symbol", default=None)
    backfill_mt5.add_argument("--stream", choices=("bars", "ticks"), default="bars")
    backfill_mt5.add_argument("--timeframe", default="M1")
    backfill_mt5.add_argument("--start", type=_parse_utc_datetime, required=True)
    backfill_mt5.add_argument("--end", type=_parse_utc_datetime, required=True)
    backfill_mt5.add_argument("--broker", default=None)
    backfill_mt5.add_argument("--broker-timezone", default=None)
    backfill_mt5.add_argument("--chunk-limit", type=int, default=DEFAULT_CHUNK_LIMIT)
    backfill_mt5.add_argument("--dsn", default=None)
    backfill_mt5.add_argument("--rpc-host", default=None)
    backfill_mt5.add_argument("--rpc-port", type=int, default=None)
    backfill_mt5.add_argument("--config", type=Path, default=None)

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


async def _run_backfill_mt5(args: argparse.Namespace) -> dict[str, Any]:
    settings = load_settings(args.config)
    dsn = args.dsn or settings.storage.timescaledb_dsn
    symbol = (args.symbol or (settings.mt5.symbols[0] if settings.mt5.symbols else "")).upper()
    if not symbol:
        raise ValueError("MT5 symbol is required (--symbol or settings.mt5.symbols)")
    broker = (args.broker or "mt5").strip().lower()
    broker_timezone = args.broker_timezone or settings.mt5.broker_timezone

    writer = TimescaleWriter(dsn)
    await writer.connect()
    source = Mt5RpcClient(
        host=args.rpc_host or settings.mt5.terminal_host,
        port=args.rpc_port or settings.mt5.terminal_port,
        broker_timezone=broker_timezone,
    )
    try:
        await source.connect()
        if args.stream == "bars":
            timeframe = Timeframe(args.timeframe.strip().upper())
            repaired = await backfill_mt5_bars(
                writer=writer,
                history_source=source,
                symbol=symbol,
                timeframe=timeframe,
                start_utc=args.start,
                end_utc=args.end,
                broker=broker,
                broker_timezone=broker_timezone,
                chunk_limit=args.chunk_limit,
            )
            return {
                "job": "backfill_mt5_bars",
                "broker": broker,
                "symbol": symbol,
                "timeframe": str(timeframe),
                "repaired": repaired,
            }

        repaired = await backfill_mt5_ticks(
            writer=writer,
            history_source=source,
            symbol=symbol,
            start_utc=args.start,
            end_utc=args.end,
            broker=broker,
            broker_timezone=broker_timezone,
            chunk_limit=args.chunk_limit,
        )
        return {
            "job": "backfill_mt5_ticks",
            "broker": broker,
            "symbol": symbol,
            "repaired": repaired,
        }
    finally:
        await source.disconnect()
        await writer.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning a process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "compact":
        result = _run_compact(args)
    elif args.command == "backfill":
        result = asyncio.run(_run_backfill(args))
    else:
        result = asyncio.run(_run_backfill_mt5(args))
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
