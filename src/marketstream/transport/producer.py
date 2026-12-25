"""Async Redpanda (Kafka API) producer using aiokafka."""

import json
from typing import Any

from aiokafka import AIOKafkaProducer

from marketstream.observability.logging import get_logger


class RedpandaProducer:
    """Thin async wrapper around AIOKafkaProducer for pre-routed envelopes."""

    def __init__(
        self,
        bootstrap_servers: str,
        producer: Any = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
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
