"""Polling collector for MT5 ticks with per-symbol cursors and dedupe."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from marketstream.contracts.mt5 import TickContract
from marketstream.ingestion.mt5_client import Mt5Client, Mt5Error
from marketstream.ingestion.mt5_mapper import broker_zone, map_tick
from marketstream.observability.logging import get_logger

TickHandler = Callable[[TickContract], Awaitable[None]]


class Mt5TickPoller:
    """Fetch new ticks per symbol since a cursor, emitting each tick once.

    The cursor is the last emitted broker ``time_msc``; ticks sharing that
    millisecond are deduplicated by (time_msc, bid, ask) so overlapping
    fetch windows never emit the same tick twice.
    """

    def __init__(
        self,
        client: Mt5Client,
        *,
        symbols: list[str],
        on_contract: TickHandler,
        broker: str = "mt5",
        broker_timezone: str = "UTC",
        poll_interval_sec: float = 0.5,
        batch_size: int = 1000,
        start_utc: datetime | None = None,
        metrics: Any = None,
    ) -> None:
        self._client = client
        self._symbols = [symbol.upper() for symbol in symbols]
        self._on_contract = on_contract
        self._broker = broker
        self._broker_timezone = broker_timezone
        self._poll_interval_sec = poll_interval_sec
        self._batch_size = batch_size
        self._start_utc = start_utc
        self._metrics = metrics
        self._cursors: dict[str, int | None] = {symbol: None for symbol in self._symbols}
        self._seen_at_cursor: dict[str, set[tuple[int, str, str]]] = {
            symbol: set() for symbol in self._symbols
        }
        self._logger = get_logger(__name__)

    def _fetch_start_utc(self, symbol: str) -> datetime:
        cursor = self._cursors[symbol]
        if cursor is None:
            return self._start_utc or datetime.now(UTC)
        zone = broker_zone(self._broker_timezone)
        wall_dt = datetime.fromtimestamp(cursor / 1000, tz=UTC).replace(tzinfo=zone)
        return wall_dt.astimezone(UTC)

    async def poll_once(self) -> int:
        """Fetch and emit new ticks for every symbol. Returns emitted count."""
        emitted = 0
        for symbol in self._symbols:
            try:
                rows = await self._client.fetch_ticks(
                    symbol, self._fetch_start_utc(symbol), self._batch_size
                )
            except Mt5Error as exc:
                if self._metrics is not None:
                    self._metrics.mt5_poll_errors_total.labels(
                        symbol=symbol, error_type=type(exc).__name__
                    ).inc()
                self._logger.warning("mt5_tick_poll_failed", symbol=symbol, error=str(exc))
                continue
            for raw in sorted(rows, key=lambda r: r.time_msc):
                cursor = self._cursors[symbol]
                key = (raw.time_msc, str(raw.bid), str(raw.ask))
                if cursor is not None and raw.time_msc < cursor:
                    continue
                if (
                    cursor is not None
                    and raw.time_msc == cursor
                    and key in self._seen_at_cursor[symbol]
                ):
                    continue
                contract = map_tick(
                    raw,
                    symbol=symbol,
                    broker=self._broker,
                    broker_timezone=self._broker_timezone,
                )
                await self._on_contract(contract)
                if cursor is None or raw.time_msc > cursor:
                    self._seen_at_cursor[symbol] = {key}
                else:
                    self._seen_at_cursor[symbol].add(key)
                self._cursors[symbol] = raw.time_msc
                emitted += 1
                if self._metrics is not None:
                    self._metrics.mt5_ticks_polled_total.labels(symbol=symbol).inc()
                    age = (datetime.now(UTC) - contract.event_time_utc).total_seconds()
                    self._metrics.mt5_last_tick_age_seconds.labels(symbol=symbol).set(max(age, 0.0))
        return emitted

    async def run(self, stop_event: asyncio.Event) -> None:
        """Poll in a loop until ``stop_event`` is set."""
        while not stop_event.is_set():
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # keep the connector alive across poll cycles
                self._logger.warning("mt5_tick_poller_error", error=str(exc))
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._poll_interval_sec)
            except TimeoutError:
                continue
