"""Unit tests for the MarketStream jobs CLI."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from marketstream.jobs.cli import build_parser, main
from marketstream.storage.bronze import BronzeParquetWriter


def _write_bronze(bronze_dir: Path) -> None:
    writer = BronzeParquetWriter(bronze_dir)
    writer.write_events(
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


@pytest.mark.unit
def test_cli_compact_runs_and_prints_summary(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _write_bronze(tmp_path)

    exit_code = main(["compact", "--date", "2026-12-04", "--bronze-dir", str(tmp_path)])

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["job"] == "compact_bronze_day"
    assert payload["date"] == "2026-12-04"
    assert payload["output"] is not None
    assert Path(payload["output"]).exists()


@pytest.mark.unit
def test_cli_parser_requires_valid_date_and_timezone_aware_input() -> None:
    parser = build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["compact", "--date", "not-a-date"])

    args = parser.parse_args(
        [
            "backfill-mt5",
            "--symbol",
            "XAUUSD",
            "--start",
            "2026-12-01T00:00:00",
            "--end",
            "2026-12-01T01:00:00",
        ]
    )
    assert args.start.tzinfo is UTC


@pytest.mark.unit
def test_cli_backfill_mt5_parser_parses_args() -> None:
    parser = build_parser()
    args = parser.parse_args(
        [
            "backfill-mt5",
            "--symbol",
            "xauusd",
            "--stream",
            "bars",
            "--timeframe",
            "m5",
            "--start",
            "2026-12-01T00:00:00Z",
            "--end",
            "2026-12-01T01:00:00Z",
            "--chunk-limit",
            "500",
        ]
    )
    assert args.command == "backfill-mt5"
    assert args.symbol == "xauusd"
    assert args.stream == "bars"
    assert args.timeframe == "m5"
    assert args.chunk_limit == 500
    assert args.start.tzinfo is not None
    assert args.end.tzinfo is not None
    assert args.end.tzinfo is UTC
