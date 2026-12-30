"""Mt5Client adapter backed by the mt5linux RPC bridge (Wine terminal).

``mt5linux`` is imported lazily so the rest of TensoriAlpha Platform (and CI on hosts
without the Wine terminal) never requires it. Synchronous RPC calls are run
in a worker thread to avoid blocking the event loop.
"""

import asyncio
import importlib
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

from tensorialpha.contracts.mt5 import Timeframe
from tensorialpha.ingestion.mt5_client import (
    Mt5ConnectionError,
    Mt5Error,
    RawBar,
    RawSymbolInfo,
    RawTick,
)
from tensorialpha.ingestion.mt5_mapper import decimal_from

_TICK_FIELDS = ("time", "bid", "ask", "last", "volume", "time_msc", "flags", "volume_real")
_BAR_FIELDS = ("time", "open", "high", "low", "close", "tick_volume", "spread", "real_volume")


def _record_dict(row: Any, field_order: Sequence[str] | None = None) -> dict[str, Any]:
    if isinstance(row, Mapping):
        return dict(row)
    if hasattr(row, "_asdict"):
        return dict(row._asdict())
    if field_order is not None and isinstance(row, Sequence) and not isinstance(row, str):
        return dict(zip(field_order, row, strict=False))
    if hasattr(row, "__dict__"):
        return dict(vars(row))
    data: dict[str, Any] = {}
    for key in field_order or ():
        if hasattr(row, key):
            data[key] = getattr(row, key)
    return data


def _bar_time_to_wall_sec(value: Any, broker_timezone: str) -> int:
    if isinstance(value, datetime):
        zone = ZoneInfo(broker_timezone)
        wall = value if value.tzinfo is None else value.astimezone(zone).replace(tzinfo=None)
        return int(wall.replace(tzinfo=UTC).timestamp())
    numeric = int(value)
    return numeric // 1000 if abs(numeric) >= 1_000_000_000_000 else numeric


def _tick_from_record(row: Any) -> RawTick:
    data = _record_dict(row, _TICK_FIELDS)
    time_msc = int(data.get("time_msc") or int(float(data.get("time", 0))) * 1000)
    return RawTick(
        time_msc=time_msc,
        bid=decimal_from(data.get("bid", 0)),
        ask=decimal_from(data.get("ask", 0)),
        last=decimal_from(data.get("last", 0)),
        volume=decimal_from(data.get("volume", data.get("volume_real", 0))),
        flags=int(data.get("flags", 0)),
    )


def _bar_from_record(row: Any, broker_timezone: str) -> RawBar:
    data = _record_dict(row, _BAR_FIELDS)
    return RawBar(
        time=_bar_time_to_wall_sec(data.get("time", 0), broker_timezone),
        open=decimal_from(data.get("open", 0)),
        high=decimal_from(data.get("high", 0)),
        low=decimal_from(data.get("low", 0)),
        close=decimal_from(data.get("close", 0)),
        tick_volume=int(data.get("tick_volume", 0)),
        spread=int(data.get("spread", 0)),
        real_volume=decimal_from(data.get("real_volume", 0)),
    )


def _symbol_info_from_record(row: Any) -> RawSymbolInfo:
    data = _record_dict(row)
    return RawSymbolInfo(
        name=str(data.get("name", "")),
        description=str(data.get("description", "")),
        digits=int(data.get("digits", 0)),
        point=decimal_from(data.get("point", 0)),
        trade_tick_size=decimal_from(data.get("trade_tick_size", 0)),
        trade_tick_value=decimal_from(data.get("trade_tick_value", 0)),
        trade_contract_size=decimal_from(data.get("trade_contract_size", 0)),
        volume_min=decimal_from(data.get("volume_min", 0)),
        volume_max=decimal_from(data.get("volume_max", 0)),
        volume_step=decimal_from(data.get("volume_step", 0)),
        currency_profit=str(data.get("currency_profit", "")),
        currency_margin=str(data.get("currency_margin", "")),
    )


class Mt5RpcClient:
    """Mt5Client implementation talking to a Wine MT5 terminal via mt5linux."""

    def __init__(
        self,
        host: str = "mt5-terminal",
        port: int = 18812,
        *,
        module: Any = None,
        broker_timezone: str = "UTC",
    ) -> None:
        self.host = host
        self.port = port
        self.broker_timezone = broker_timezone
        self._module = module
        self._connected = False

    def _load_module(self) -> Any:
        if self._module is not None:
            return self._module
        try:
            package = importlib.import_module("mt5linux")
        except Exception as exc:
            raise Mt5ConnectionError(
                "mt5linux is not available; install it in the MT5 connector image"
            ) from exc
        factory = getattr(package, "MetaTrader5", None)
        self._module = factory() if factory is not None else package
        return self._module

    def _require_connected(self) -> Any:
        if not self._connected:
            raise Mt5ConnectionError("Mt5RpcClient is not connected; call connect() first")
        return self._module

    def _broker_naive(self, start_utc: datetime) -> datetime:
        zone = ZoneInfo(self.broker_timezone)
        aware = start_utc if start_utc.tzinfo is not None else start_utc.replace(tzinfo=UTC)
        return aware.astimezone(zone).replace(tzinfo=None)

    async def connect(self) -> None:
        module = self._load_module()

        def _initialize() -> None:
            result = module.initialize(host=self.host, port=self.port)
            if result is False:
                raise Mt5ConnectionError(
                    f"mt5 initialize failed for {self.host}:{self.port}; "
                    "is the Wine terminal running and logged in?"
                )

        try:
            await asyncio.to_thread(_initialize)
        except Mt5ConnectionError:
            raise
        except Exception as exc:
            raise Mt5ConnectionError(f"mt5 initialize error: {exc}") from exc
        self._connected = True

    async def disconnect(self) -> None:
        if self._module is None:
            self._connected = False
            return

        def _shutdown() -> None:
            shutdown = getattr(self._module, "shutdown", None)
            if shutdown is not None:
                shutdown()

        try:
            await asyncio.to_thread(_shutdown)
        except Exception:
            pass
        finally:
            self._connected = False

    async def list_symbols(self) -> list[RawSymbolInfo]:
        module = self._require_connected()
        rows = await asyncio.to_thread(module.symbols_get)
        if rows is None:
            raise Mt5Error("symbols_get failed on MT5 terminal")
        return [_symbol_info_from_record(row) for row in rows]

    async def symbol_info(self, symbol: str) -> RawSymbolInfo | None:
        module = self._require_connected()
        row = await asyncio.to_thread(module.symbol_info, symbol)
        return _symbol_info_from_record(row) if row is not None else None

    async def fetch_ticks(self, symbol: str, start_time_utc: datetime, count: int) -> list[RawTick]:
        module = self._require_connected()
        start = self._broker_naive(start_time_utc)
        rows = await asyncio.to_thread(module.copy_ticks_from, symbol, start, count)
        if rows is None:
            raise Mt5Error(f"copy_ticks_from failed for {symbol} from {start.isoformat()}")
        return [_tick_from_record(row) for row in rows]

    async def fetch_bars(
        self, symbol: str, timeframe: Timeframe, start_time_utc: datetime, count: int
    ) -> list[RawBar]:
        module = self._require_connected()
        constant = getattr(module, f"TIMEFRAME_{timeframe.value}", timeframe.value)
        start = self._broker_naive(start_time_utc)
        rows = await asyncio.to_thread(module.copy_rates_from, symbol, constant, start, count)
        if rows is None:
            raise Mt5Error(
                f"copy_rates_from failed for {symbol} {timeframe.value} from {start.isoformat()}"
            )
        return [_bar_from_record(row, self.broker_timezone) for row in rows]
