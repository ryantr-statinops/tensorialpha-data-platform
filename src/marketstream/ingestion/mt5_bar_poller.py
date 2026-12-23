"""Polling collector for closed MT5 bars per symbol/timeframe pair."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from marketstream.contracts.mt5 import BarContract, Timeframe
from marketstream.ingestion.mt5_client import Mt5Client, Mt5Error
from marketstream.ingestion.mt5_mapper import map_bar
from marketstream.observability.logging import get_logger

BarHandler = Callable[[BarContract], Awaitable[None]]


class Mt5BarPoller:
    """Fetch bars per (symbol, timeframe) and emit only closed bars once.

    The cursor is the last emitted bar's UTC open time; each poll refetches
    from that open time and skips anything at or before it, so the current
    partial bar is never emitted and closed bars are emitted exactly once.
    """

    def __init__(
        self,
        client: Mt5Client,
        *,
        symbols: list[str],
        timeframes: list[Timeframe],
        on_contract: BarHandler,
        broker: str = "mt5",
        broker_timezone: str = "UTC",
        poll_interval_sec: float = 5.0,
        bars_per_poll: int = 10,
        start_utc: datetime | None = None,
        metrics: Any = None,
    ) -> None:
        self._client = client
        self._symbols = [symbol.upper() for symbol in symbols]
        self._timeframes = list(timeframes)
        self._on_contract = on_contract
        self._broker = broker
        self._broker_timezone = broker_timezone
        self._poll_interval_sec = poll_interval_sec
        self._bars_per_poll = bars_per_poll
        self._start_utc = start_utc
        self._metrics = metrics
        self._cursors: dict[tuple[str, Timeframe], int | None] = {
            (symbol, timeframe): None for symbol in self._symbols for timeframe in self._timeframes
        }
        self._logger = get_logger(__name__)

    def _fetch_start_utc(self, pair: tuple[str, Timeframe]) -> datetime:
        cursor = self._cursors[pair]
        if cursor is None:
            return self._start_utc or datetime.now(UTC)
        return datetime.fromtimestamp(cursor / 1000, tz=UTC)

    async def poll_once(self) -> int:
        """Fetch bars for every pair and emit newly closed bars."""
        emitted = 0
        now_ms = int(datetime.now(UTC).timestamp() * 1000)
        for symbol in self._symbols:
            for timeframe in self._timeframes:
                pair = (symbol, timeframe)
                try:
                    rows = await self._client.fetch_bars(
                        symbol, timeframe, self._fetch_start_utc(pair), self._bars_per_poll
                    )
                except Mt5Error as exc:
                    if self._metrics is not None:
                        self._metrics.mt5_poll_errors_total.labels(
                            symbol=symbol, error_type=type(exc).__name__
                        ).inc()
                    self._logger.warning(
                        "mt5_bar_poll_failed",
                        symbol=symbol,
                        timeframe=timeframe.value,
                        error=str(exc),
                    )
                    continue
                for raw in sorted(rows, key=lambda r: r.time):
                    contract = map_bar(
                        raw,
                        symbol=symbol,
                        timeframe=timeframe,
                        broker=self._broker,
                        broker_timezone=self._broker_timezone,
                    )
                    if contract.close_time_ms > now_ms:
                        continue  # partial bar: not closed yet
                    cursor = self._cursors[pair]
                    if cursor is not None and contract.open_time_ms <= cursor:
                        continue
                    await self._on_contract(contract)
                    self._cursors[pair] = contract.open_time_ms
                    emitted += 1
                    if self._metrics is not None:
                        self._metrics.mt5_bars_polled_total.labels(
                            symbol=symbol, timeframe=timeframe.value
                        ).inc()
        return emitted

    async def run(self, stop_event: asyncio.Event) -> None:
        """Poll in a loop until ``stop_event`` is set."""
        while not stop_event.is_set():
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # keep the connector alive across poll cycles
                self._logger.warning("mt5_bar_poller_error", error=str(exc))
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._poll_interval_sec)
            except TimeoutError:
                continue
