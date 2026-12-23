"""Replay MT5 client backed by in-memory records or a JSONL fixture file."""

import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from marketstream.contracts.mt5 import Timeframe
from marketstream.ingestion.mt5_client import RawBar, RawSymbolInfo, RawTick
from marketstream.ingestion.mt5_mapper import decimal_from


def _record_decimal(record: dict[str, Any], key: str, default: str = "0") -> Decimal:
    return decimal_from(record.get(key, default))


def _first_decimal(record: dict[str, Any], *keys: str) -> Decimal:
    for key in keys:
        if key in record:
            return decimal_from(record[key])
    return Decimal("0")


class ReplayMt5Client:
    """Deterministic Mt5Client for local development, demos, and CI."""

    def __init__(
        self,
        ticks_by_symbol: dict[str, list[RawTick]] | None = None,
        bars_by_symbol_timeframe: dict[tuple[str, Timeframe], list[RawBar]] | None = None,
        symbols_by_name: dict[str, RawSymbolInfo] | None = None,
    ) -> None:
        self._ticks = {
            symbol.upper(): sorted(rows, key=lambda r: r.time_msc)
            for symbol, rows in (ticks_by_symbol or {}).items()
        }
        self._bars = {
            (symbol.upper(), timeframe): sorted(rows, key=lambda r: r.time)
            for (symbol, timeframe), rows in (bars_by_symbol_timeframe or {}).items()
        }
        self._symbols = {name.upper(): info for name, info in (symbols_by_name or {}).items()}
        self.connected = False

    @classmethod
    def from_jsonl(cls, path: Path) -> "ReplayMt5Client":
        """Load ticks/bars/symbol specs from a JSONL fixture file.

        Each non-empty line is an object with ``kind`` of ``tick``, ``bar``,
        or ``symbol`` plus the fields of the corresponding raw DTO.
        """
        ticks: dict[str, list[RawTick]] = {}
        bars: dict[tuple[str, Timeframe], list[RawBar]] = {}
        symbols: dict[str, RawSymbolInfo] = {}

        for line_number, line in enumerate(Path(path).read_text().splitlines(), start=1):
            if not line.strip():
                continue
            record = json.loads(line)
            kind = str(record.get("kind", "")).strip().lower()
            if kind == "tick":
                symbol = str(record["symbol"]).upper()
                ticks.setdefault(symbol, []).append(
                    RawTick(
                        time_msc=int(record["time_msc"]),
                        bid=_record_decimal(record, "bid"),
                        ask=_record_decimal(record, "ask"),
                        last=_record_decimal(record, "last"),
                        volume=_record_decimal(record, "volume"),
                        flags=int(record.get("flags", 0)),
                    )
                )
            elif kind == "bar":
                symbol = str(record["symbol"]).upper()
                timeframe = Timeframe(str(record["timeframe"]).upper())
                bars.setdefault((symbol, timeframe), []).append(
                    RawBar(
                        time=int(record["time"]),
                        open=_record_decimal(record, "open"),
                        high=_record_decimal(record, "high"),
                        low=_record_decimal(record, "low"),
                        close=_record_decimal(record, "close"),
                        tick_volume=int(record.get("tick_volume", 0)),
                        spread=int(record.get("spread", 0)),
                        real_volume=_record_decimal(record, "real_volume"),
                    )
                )
            elif kind == "symbol":
                name = str(record.get("symbol", record.get("name", ""))).upper()
                symbols[name] = RawSymbolInfo(
                    name=name,
                    description=str(record.get("description", "")),
                    digits=int(record["digits"]),
                    point=_record_decimal(record, "point"),
                    trade_tick_size=_first_decimal(record, "trade_tick_size", "tick_size"),
                    trade_tick_value=_record_decimal(record, "trade_tick_value"),
                    trade_contract_size=_first_decimal(
                        record, "trade_contract_size", "contract_size"
                    ),
                    volume_min=_record_decimal(record, "volume_min"),
                    volume_max=_record_decimal(record, "volume_max"),
                    volume_step=_record_decimal(record, "volume_step"),
                    currency_profit=str(record.get("currency_profit", "")),
                    currency_margin=str(record.get("currency_margin", "")),
                )
            else:
                raise ValueError(f"line {line_number}: unknown replay kind {kind!r}")
        return cls(ticks_by_symbol=ticks, bars_by_symbol_timeframe=bars, symbols_by_name=symbols)

    async def connect(self) -> None:
        self.connected = True

    async def disconnect(self) -> None:
        self.connected = False

    async def list_symbols(self) -> list[RawSymbolInfo]:
        return [self._symbols[name] for name in sorted(self._symbols)]

    async def symbol_info(self, symbol: str) -> RawSymbolInfo | None:
        return self._symbols.get(symbol.upper())

    async def fetch_ticks(self, symbol: str, start_time_utc: datetime, count: int) -> list[RawTick]:
        start_ms = int(start_time_utc.timestamp() * 1000)
        rows = [t for t in self._ticks.get(symbol.upper(), []) if t.time_msc >= start_ms]
        return rows[:count]

    async def fetch_bars(
        self, symbol: str, timeframe: Timeframe, start_time_utc: datetime, count: int
    ) -> list[RawBar]:
        start_sec = int(start_time_utc.timestamp())
        rows = [b for b in self._bars.get((symbol.upper(), timeframe), []) if b.time >= start_sec]
        return rows[:count]
