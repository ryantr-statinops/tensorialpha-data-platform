"""Async Redpanda consumer with validation gate and DLQ handling."""

from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
import json
from typing import Any

from aiokafka import AIOKafkaConsumer

from marketstream.contracts.events import MarketContract, validate_market_event
from marketstream.observability.logging import get_logger
from marketstream.observability.metrics import MarketStreamMetrics

ContractHandler = Callable[[dict[str, Any], MarketContract], Awaitable[None]]
DeadLetterHandler = Callable[[bytes | str, str], Awaitable[None]]


class RedpandaConsumer:
    """Consumes raw envelopes from Redpanda, validates contracts, and routes DLQ."""

    def __init__(
        self,
        bootstrap_servers: str,
        topics: list[str],
        group_id: str,
        on_valid_event: ContractHandler,
        on_dead_letter: DeadLetterHandler | None = None,
        metrics: MarketStreamMetrics | None = None,
        consumer: Any = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topics = topics
        self.group_id = group_id
        self.on_valid_event = on_valid_event
        self.on_dead_letter = on_dead_letter
        self.metrics = metrics
        self._consumer = consumer
        self.logger = get_logger(__name__)

    async def start(self) -> None:
        if self._consumer is None:
            self._consumer = AIOKafkaConsumer(
                *self.topics,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
        await self._consumer.start()

    async def stop(self) -> None:
        if self._consumer is not None:
            await self._consumer.stop()

    async def process_raw_message(self, raw_value: bytes | str) -> bool:
        """Decode, validate, and dispatch a single message. Returns False if dropped."""
        try:
            text = raw_value.decode("utf-8") if isinstance(raw_value, bytes) else raw_value
            envelope: dict[str, Any] = json.loads(text)
            payload = envelope.get("payload", envelope)
            ingest_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            contract = validate_market_event(payload, ingest_time_ms=ingest_ms)
        except Exception as exc:
            reason = type(exc).__name__
            if self.metrics is not None:
                self.metrics.events_dropped_total.labels("processor", "BTCUSDT", reason).inc()
            self.logger.warning("event_dropped_dlq", reason=reason, error=str(exc))
            if self.on_dead_letter is not None:
                await self.on_dead_letter(raw_value, str(exc))
            return False

        await self.on_valid_event(envelope, contract)
        return True

    async def run(self) -> None:
        """Continuously consume and process messages until stopped."""
        if self._consumer is None:
            raise RuntimeError("RedpandaConsumer has not been started")
        async for msg in self._consumer:
            await self.process_raw_message(msg.value)
