"""In-memory L2 Order Book state machine with Binance sequence verification and resync."""

from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from enum import StrEnum
import uuid

from marketstream.contracts.events import BinanceDepthDiffContract, DepthSnapshotContract
from marketstream.observability.logging import get_logger
from marketstream.observability.metrics import MarketStreamMetrics


class SyncStatus(StrEnum):
    UNINITIALIZED = "UNINITIALIZED"
    SYNCHRONIZED = "SYNCHRONIZED"
    DESYNCHRONIZED = "DESYNCHRONIZED"


@dataclass(frozen=True)
class OrderBookSnapshotGold:
    """Curated Gold snapshot derived from a synchronized L2 order book."""

    snapshot_id: str
    symbol: str
    last_update_id: int
    snapshot_time_utc: datetime
    best_bid_price: Decimal
    best_bid_qty: Decimal
    best_ask_price: Decimal
    best_ask_qty: Decimal
    spread: Decimal
    mid_price: Decimal
    top_10_bids: list[list[str]]
    top_10_asks: list[list[str]]
    sync_status: str


class OrderBookL2Engine:
    """Maintains Top-N Bids/Asks in memory and enforces Binance sequence continuity."""

    def __init__(
        self,
        symbol: str = "BTCUSDT",
        max_depth: int = 1000,
        metrics: MarketStreamMetrics | None = None,
    ) -> None:
        self.symbol = symbol
        self.max_depth = max_depth
        self.metrics = metrics
        self.logger = get_logger(__name__)

        self.status: SyncStatus = SyncStatus.UNINITIALIZED
        self.last_update_id: int | None = None
        self.bids: dict[Decimal, Decimal] = {}
        self.asks: dict[Decimal, Decimal] = {}
        self._buffer: deque[BinanceDepthDiffContract] = deque()
        self._synced_from_snapshot: bool = False

    def reset(self) -> None:
        """Clear in-memory order book state and buffer."""
        self.bids.clear()
        self.asks.clear()
        self._buffer.clear()
        self.last_update_id = None
        self._synced_from_snapshot = False
        self.status = SyncStatus.DESYNCHRONIZED

    def apply_snapshot(self, snapshot: DepthSnapshotContract) -> None:
        """Load REST snapshot and reconcile any buffered depth diffs."""
        self.bids = {p: q for p, q in snapshot.bids if q > Decimal("0")}
        self.asks = {p: q for p, q in snapshot.asks if q > Decimal("0")}
        self._trim_levels()
        self.last_update_id = snapshot.last_update_id
        self._synced_from_snapshot = False
        self.status = SyncStatus.SYNCHRONIZED

        while self._buffer:
            diff = self._buffer.popleft()
            self._apply_buffered_diff(diff)

    def process_diff(self, diff: BinanceDepthDiffContract) -> bool:
        """Process an incoming depth diff. Returns False if a sequence gap triggers resync."""
        if self.last_update_id is None or self.status == SyncStatus.DESYNCHRONIZED:
            self._buffer.append(diff)
            return True

        if not self._synced_from_snapshot:
            return self._apply_buffered_diff(diff)

        # Live continuity check: U == previous_u + 1 (or U <= prev + 1 <= u)
        expected_next = self.last_update_id + 1
        if diff.final_update_id <= self.last_update_id:
            return True
        if diff.first_update_id > expected_next:
            self._handle_sequence_gap(expected_next, diff.first_update_id)
            return False

        self._apply_levels(diff)
        self.last_update_id = diff.final_update_id
        self.status = SyncStatus.SYNCHRONIZED
        return True

    def _apply_buffered_diff(self, diff: BinanceDepthDiffContract) -> bool:
        assert self.last_update_id is not None
        if diff.final_update_id <= self.last_update_id:
            return True

        target = self.last_update_id + 1
        if not self._synced_from_snapshot:
            if diff.first_update_id <= target <= diff.final_update_id:
                self._apply_levels(diff)
                self.last_update_id = diff.final_update_id
                self._synced_from_snapshot = True
                self.status = SyncStatus.SYNCHRONIZED
                return True
            if diff.first_update_id > target:
                self._handle_sequence_gap(target, diff.first_update_id)
                return False
            return True

        if diff.first_update_id > target:
            self._handle_sequence_gap(target, diff.first_update_id)
            return False

        self._apply_levels(diff)
        self.last_update_id = diff.final_update_id
        return True

    def _handle_sequence_gap(self, expected_u: int, actual_u: int) -> None:
        if self.metrics is not None:
            self.metrics.orderbook_sequence_gaps_total.labels(self.symbol).inc()
        self.logger.warning(
            "orderbook_sequence_gap",
            symbol=self.symbol,
            expected_u=expected_u,
            actual_u=actual_u,
        )
        self.reset()

    def _apply_levels(self, diff: BinanceDepthDiffContract) -> None:
        for price, qty in diff.bids:
            if qty == Decimal("0"):
                self.bids.pop(price, None)
            else:
                self.bids[price] = qty

        for price, qty in diff.asks:
            if qty == Decimal("0"):
                self.asks.pop(price, None)
            else:
                self.asks[price] = qty

        self._trim_levels()

    def _trim_levels(self) -> None:
        if len(self.bids) > self.max_depth:
            top_bids = sorted(self.bids.keys(), reverse=True)[: self.max_depth]
            self.bids = {p: self.bids[p] for p in top_bids}
        if len(self.asks) > self.max_depth:
            top_asks = sorted(self.asks.keys())[: self.max_depth]
            self.asks = {p: self.asks[p] for p in top_asks}

    def top_bids(self, n: int = 10) -> list[tuple[Decimal, Decimal]]:
        return sorted(self.bids.items(), key=lambda x: x[0], reverse=True)[:n]

    def top_asks(self, n: int = 10) -> list[tuple[Decimal, Decimal]]:
        return sorted(self.asks.items(), key=lambda x: x[0])[:n]

    def to_gold_snapshot(self, snapshot_time_utc: datetime | None = None) -> OrderBookSnapshotGold:
        """Build a Gold snapshot record. Raises RuntimeError if not SYNCHRONIZED."""
        if self.status != SyncStatus.SYNCHRONIZED or self.last_update_id is None:
            raise RuntimeError(f"Cannot emit Gold snapshot while status={self.status}")
        if not self.bids or not self.asks:
            raise RuntimeError("Order book has empty bids or asks")

        bids_10 = self.top_bids(10)
        asks_10 = self.top_asks(10)
        best_bid_price, best_bid_qty = bids_10[0]
        best_ask_price, best_ask_qty = asks_10[0]
        spread = best_ask_price - best_bid_price
        mid_price = (best_ask_price + best_bid_price) / Decimal("2")

        return OrderBookSnapshotGold(
            snapshot_id=str(uuid.uuid4()),
            symbol=self.symbol,
            last_update_id=self.last_update_id,
            snapshot_time_utc=snapshot_time_utc or datetime.now(timezone.utc),
            best_bid_price=best_bid_price,
            best_bid_qty=best_bid_qty,
            best_ask_price=best_ask_price,
            best_ask_qty=best_ask_qty,
            spread=spread,
            mid_price=mid_price,
            top_10_bids=[[str(p), str(q)] for p, q in bids_10],
            top_10_asks=[[str(p), str(q)] for p, q in asks_10],
            sync_status=self.status.value,
        )
