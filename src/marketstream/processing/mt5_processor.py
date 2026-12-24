"""MT5 event processing: validate envelopes and route to Bronze/Timescale."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from marketstream.contracts.mt5 import (
    BarContract,
    TickContract,
    validate_mt5_event,
)
from marketstream.observability.logging import get_logger
from marketstream.observability.metrics import MarketStreamMetrics
from marketstream.processing.mt5_normalizer import (
    NormalizedMt5Bar,
    NormalizedMt5Tick,
    normalize_mt5_bar,
    normalize_mt5_tick,
)

Mt5Normalized = NormalizedMt5Tick | NormalizedMt5Bar


class Mt5BronzeSink(Protocol):
    def write_mt5_envelope(self, envelope: dict[str, Any]) -> Path: ...


class Mt5TimescaleSink(Protocol):
    async def upsert_mt5_tick(self, tick: NormalizedMt5Tick) -> None: ...

    async def upsert_mt5_bar(self, bar: NormalizedMt5Bar) -> None: ...


class Mt5EventProcessor:
    """Validates MT5 envelopes and writes them to Bronze and TimescaleDB."""

    def __init__(
        self,
        bronze: Mt5BronzeSink,
        timescale: Mt5TimescaleSink,
        metrics: MarketStreamMetrics | None = None,
    ) -> None:
        self.bronze = bronze
        self.timescale = timescale
        self.metrics = metrics
        self.logger = get_logger(__name__)

    async def process_envelope(
        self,
        envelope: dict[str, Any],
        ingested_at_utc: datetime | None = None,
    ) -> Mt5Normalized | None:
        """Validate, archive, and persist one MT5 envelope.

        Invalid envelopes are logged and dropped, returning ``None``.
        """
        ingested = ingested_at_utc or datetime.now(UTC)
        try:
            contract = validate_mt5_event(envelope)
        except Exception as exc:
            reason = type(exc).__name__
            if self.metrics is not None:
                self.metrics.events_dropped_total.labels("processor-mt5", "MT5", reason).inc()
            self.logger.warning("mt5_event_dropped", reason=reason, error=str(exc))
            return None

        if isinstance(contract, TickContract):
            normalized: Mt5Normalized = normalize_mt5_tick(contract, ingested)
            self.bronze.write_mt5_envelope(envelope)
            await self.timescale.upsert_mt5_tick(normalized)
        else:
            bar_contract: BarContract = contract
            normalized = normalize_mt5_bar(bar_contract, ingested)
            self.bronze.write_mt5_envelope(envelope)
            await self.timescale.upsert_mt5_bar(normalized)
        return normalized
