"""MT5 BFF REST API endpoints for symbols, bars, latest ticks, and status."""

from typing import Any

from fastapi import APIRouter

from marketstream.config import Settings
from marketstream.distribution.schemas import SymbolsResponse, SymbolSummary


def create_mt5_api_router(
    settings: Settings,
    repository: Any = None,
) -> APIRouter:
    """Create the /api/v1 MT5 BFF router."""
    router = APIRouter(prefix="/api/v1", tags=["mt5"])
    configured_symbols = list(settings.mt5.symbols)
    configured_timeframes = list(settings.mt5.timeframes)
    broker = settings.mt5.broker

    @router.get("/symbols", response_model=SymbolsResponse)
    def list_symbols() -> SymbolsResponse:
        return SymbolsResponse(
            symbols=[
                SymbolSummary(
                    symbol=symbol,
                    broker=broker,
                    timeframes=configured_timeframes,
                )
                for symbol in configured_symbols
            ]
        )

    return router
