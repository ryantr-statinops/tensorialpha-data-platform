"""Async Binance Spot REST client for depth snapshots and historical klines."""

from typing import Any

import aiohttp


class BinanceRestClient:
    """Thin async HTTP client for Binance Spot public REST endpoints."""

    def __init__(
        self,
        base_url: str = "https://api.binance.com/api/v3",
        timeout_seconds: float = 10.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = aiohttp.ClientTimeout(total=timeout_seconds)

    async def fetch_depth_snapshot(
        self,
        symbol: str = "BTCUSDT",
        limit: int = 1000,
        session: aiohttp.ClientSession | None = None,
    ) -> dict[str, Any]:
        """Fetch L2 order book snapshot from GET /api/v3/depth."""
        url = f"{self.base_url}/depth"
        params = {"symbol": symbol.upper(), "limit": limit}
        if session is not None:
            async with session.get(url, params=params, timeout=self.timeout) as resp:
                resp.raise_for_status()
                return await resp.json()

        async with aiohttp.ClientSession(timeout=self.timeout) as own_session:
            async with own_session.get(url, params=params) as resp:
                resp.raise_for_status()
                return await resp.json()

    async def fetch_klines(
        self,
        symbol: str = "BTCUSDT",
        interval: str = "1m",
        limit: int = 100,
        start_time_ms: int | None = None,
        end_time_ms: int | None = None,
        session: aiohttp.ClientSession | None = None,
    ) -> list[list[Any]]:
        """Fetch historical klines from GET /api/v3/klines."""
        url = f"{self.base_url}/klines"
        params: dict[str, Any] = {"symbol": symbol.upper(), "interval": interval, "limit": limit}
        if start_time_ms is not None:
            params["startTime"] = start_time_ms
        if end_time_ms is not None:
            params["endTime"] = end_time_ms
        if session is not None:
            async with session.get(url, params=params, timeout=self.timeout) as resp:
                resp.raise_for_status()
                return await resp.json()

        async with aiohttp.ClientSession(timeout=self.timeout) as own_session:
            async with own_session.get(url, params=params) as resp:
                resp.raise_for_status()
                return await resp.json()
