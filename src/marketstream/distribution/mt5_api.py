"""MT5 BFF REST API endpoints for symbols, bars, latest ticks, and status."""

from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query

from marketstream.config import Settings
from marketstream.contracts.mt5 import Timeframe
from marketstream.distribution.mt5_queries import Mt5QueryRepository
from marketstream.distribution.schemas import (
    BarsResponse,
    LatestTickResponse,
    Mt5BarOut,
    Mt5TickOut,
    StatusResponse,
    SymbolsResponse,
    SymbolSummary,
)


def create_mt5_api_router(
    settings: Settings,
    repository: Mt5QueryRepository | Any = None,
) -> APIRouter:
    """Create the /api/v1 MT5 BFF router."""
    router = APIRouter(prefix="/api/v1", tags=["mt5"])
    configured_symbols = list(settings.mt5.symbols)
    configured_timeframes = list(settings.mt5.timeframes)
    broker = settings.mt5.broker

    def _require_symbol(symbol: str) -> str:
        normalized = symbol.strip().upper()
        if normalized not in configured_symbols:
            raise HTTPException(status_code=404, detail=f"Unknown MT5 symbol: {normalized}")
        return normalized

    def _require_utc(value: datetime | None, field: str) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            raise HTTPException(status_code=400, detail=f"{field} must be timezone-aware")
        return value.astimezone(UTC)

    def _require_repository() -> Mt5QueryRepository:
        if repository is None:
            raise HTTPException(status_code=503, detail="MT5 query repository is unavailable")
        return repository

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

    @router.get("/bars", response_model=BarsResponse)
    async def get_bars(
        symbol: Annotated[str, Query(min_length=1, max_length=32)],
        timeframe: Annotated[Timeframe, Query()],
        limit: Annotated[int, Query(ge=1, le=5000)] = 500,
        start: Annotated[datetime | None, Query()] = None,
        end: Annotated[datetime | None, Query()] = None,
    ) -> BarsResponse:
        normalized_symbol = _require_symbol(symbol)
        start_utc = _require_utc(start, "start")
        end_utc = _require_utc(end, "end")
        if start_utc is not None and end_utc is not None and start_utc >= end_utc:
            raise HTTPException(status_code=400, detail="start must be before end")
        repo = _require_repository()
        try:
            bars = await repo.fetch_bars(
                broker=broker,
                symbol=normalized_symbol,
                timeframe=timeframe,
                limit=limit,
                start_utc=start_utc,
                end_utc=end_utc,
            )
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=503, detail="MT5 history query failed") from exc
        return BarsResponse(
            broker=broker,
            symbol=normalized_symbol,
            timeframe=timeframe,
            bars=[Mt5BarOut.model_validate(bar) for bar in bars],
        )

    @router.get("/ticks/latest", response_model=LatestTickResponse)
    async def get_latest_tick(
        symbol: Annotated[str, Query(min_length=1, max_length=32)],
    ) -> LatestTickResponse:
        normalized_symbol = _require_symbol(symbol)
        repo = _require_repository()
        try:
            tick = await repo.fetch_latest_tick(broker=broker, symbol=normalized_symbol)
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=503, detail="MT5 tick query failed") from exc
        if tick is None:
            raise HTTPException(
                status_code=404,
                detail=f"No ticks found for MT5 symbol: {normalized_symbol}",
            )
        return LatestTickResponse(
            broker=broker,
            symbol=normalized_symbol,
            tick=Mt5TickOut.model_validate(tick),
        )

    @router.get("/status", response_model=StatusResponse)
    async def get_status() -> StatusResponse:
        database_status = "ok"
        overall_status = "ok"
        try:
            if repository is None:
                raise RuntimeError("no repository configured")
            healthy = await repository.ping()
            if not healthy:
                raise RuntimeError("ping returned false")
        except Exception:
            database_status = "unavailable"
            overall_status = "degraded"
        return StatusResponse(
            status=overall_status,
            service="marketstream-distribution",
            broker=broker,
            symbols=configured_symbols,
            timeframes=configured_timeframes,
            database=database_status,
            server_time_utc=datetime.now(UTC),
        )

    return router
