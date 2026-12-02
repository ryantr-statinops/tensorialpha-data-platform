"""Connection lifecycle states and exponential backoff with random jitter."""

from enum import StrEnum
import random


class ConnectionState(StrEnum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    CONNECTED = "CONNECTED"
    RECONNECTING = "RECONNECTING"
    WAITING_BACKOFF = "WAITING_BACKOFF"
    FATAL_ERROR = "FATAL_ERROR"


def compute_backoff_delay(
    retry_count: int,
    base_seconds: float = 1.0,
    max_seconds: float = 60.0,
    jitter_max_seconds: float = 1.0,
    rng: random.Random | None = None,
) -> float:
    """Calculate exponential backoff delay plus uniform random jitter."""
    if retry_count < 0:
        raise ValueError("retry_count must be >= 0")
    generator = rng or random.Random()
    exp_delay = min(max_seconds, base_seconds * (2**retry_count))
    jitter = generator.uniform(0.0, jitter_max_seconds)
    return min(max_seconds, exp_delay + jitter)
