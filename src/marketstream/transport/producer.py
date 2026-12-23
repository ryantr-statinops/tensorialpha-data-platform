"""Async Redpanda (Kafka API) producer using aiokafka."""

import json
from typing import Any

from aiokafka import AIOKafkaProducer

from marketstream.config import TopicsConfig
from marketstream.observability.logging import get_logger


def resolve_topic_for_envelope(envelope: dict[str, Any], topics: TopicsConfig) -> str:
    """Route a raw market envelope to its canonical Redpanda topic."""
    payload = envelope.get("payload", {})
    event_type = payload.get("e")
    if event_type == "trade":
        return topics.trades
    if event_type == "kline":
        return topics.klines
    if event_type == "depthUpdate":
        return topics.depth_diffs
    raise ValueError(f"Unknown event_type for routing: {event_type!r}")


class RedpandaProducer:
    """Thin async wrapper around AIOKafkaProducer."""

    def __init__(
        self,
        bootstrap_servers: str,
        topics: TopicsConfig,
        producer: Any = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topics = topics
        self._producer = producer
        self.logger = get_logger(__name__)

    async def start(self) -> None:
        if self._producer is None:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                acks="all",
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            )
        await self._producer.start()

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()

    async def send_message(self, topic: str, value: dict[str, Any], key: str) -> None:
        """Publish a pre-routed envelope to an explicit topic."""
        if self._producer is None:
            raise RuntimeError("RedpandaProducer has not been started")
        await self._producer.send_and_wait(topic, value=value, key=key)

    async def send_envelope(self, envelope: dict[str, Any]) -> None:
        """Serialize and publish an event envelope to the appropriate topic."""
        topic = resolve_topic_for_envelope(envelope, self.topics)
        symbol = envelope.get("symbol", "BTCUSDT")
        await self.send_message(topic, envelope, key=symbol)
