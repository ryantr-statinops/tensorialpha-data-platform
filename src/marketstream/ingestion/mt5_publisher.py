"""Publish validated MT5 contracts as Redpanda envelopes."""

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Protocol

from marketstream.config import Mt5Config
from marketstream.contracts.mt5 import Mt5Contract, mt5_stream_type_for_contract


class _MessageProducer(Protocol):
    async def send_message(self, topic: str, value: dict[str, Any], key: str) -> None: ...


def _jsonable(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def envelope_for_contract(
    contract: Mt5Contract,
    *,
    event_id: str | None = None,
    ingested_at_utc: datetime | None = None,
) -> dict[str, Any]:
    """Build the standard MarketStream envelope for an MT5 contract."""
    ingested = ingested_at_utc or datetime.now(UTC)
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "source": "mt5",
        "broker": contract.broker,
        "symbol": contract.symbol,
        "stream_type": mt5_stream_type_for_contract(contract),
        "ingested_at_utc": ingested.astimezone(UTC).isoformat(),
        "connection_id": "mt5-connector",
        "payload": _jsonable(contract.model_dump()),
    }


class Mt5EnvelopePublisher:
    """Route MT5 tick/bar contracts to per-symbol Redpanda topics."""

    def __init__(self, producer: _MessageProducer, config: Mt5Config) -> None:
        self._producer = producer
        self._config = config

    async def publish(self, contract: Mt5Contract) -> dict[str, Any]:
        envelope = envelope_for_contract(contract)
        topic = self._config.topic_for(contract.symbol, envelope["stream_type"])
        await self._producer.send_message(topic, envelope, key=contract.symbol)
        return envelope

    async def __call__(self, contract: Mt5Contract) -> None:
        await self.publish(contract)
