"""Unit and chaos tests for L2 Order Book synchronization and sequence gap resync."""

from decimal import Decimal

from prometheus_client import CollectorRegistry
import pytest

from marketstream.contracts.events import BinanceDepthDiffContract, DepthSnapshotContract
from marketstream.observability.metrics import MarketStreamMetrics
from marketstream.processing.orderbook import OrderBookL2Engine, SyncStatus


def _make_diff(u_start: int, u_end: int, bids=None, asks=None) -> BinanceDepthDiffContract:
    return BinanceDepthDiffContract.model_validate(
        {
            "e": "depthUpdate",
            "E": 1700000000500,
            "s": "BTCUSDT",
            "U": u_start,
            "u": u_end,
            "b": bids or [],
            "a": asks or [],
        }
    )


def test_orderbook_snapshot_and_buffered_diff_sync() -> None:
    engine = OrderBookL2Engine(symbol="BTCUSDT")

    # Diffs arrive before snapshot
    engine.process_diff(_make_diff(98, 100, bids=[["95000.00", "1.0"]]))  # stale once N=100
    engine.process_diff(
        _make_diff(101, 103, bids=[["95005.00", "2.5"]], asks=[["95010.00", "0.0"]])
    )

    snapshot = DepthSnapshotContract.model_validate(
        {
            "lastUpdateId": 100,
            "bids": [["95000.00", "1.5"]],
            "asks": [["95010.00", "3.0"], ["95015.00", "1.2"]],
        }
    )
    engine.apply_snapshot(snapshot)

    assert engine.status == SyncStatus.SYNCHRONIZED
    assert engine.last_update_id == 103
    gold = engine.to_gold_snapshot()
    assert gold.best_bid_price == Decimal("95005.00")
    assert gold.best_ask_price == Decimal("95015.00")
    assert gold.spread == Decimal("10.00")
    assert gold.mid_price == Decimal("95010.00")


def test_orderbook_chaos_sequence_gap_triggers_desync_and_resync() -> None:
    registry = CollectorRegistry()
    metrics = MarketStreamMetrics(registry=registry)
    engine = OrderBookL2Engine(symbol="BTCUSDT", metrics=metrics)

    engine.apply_snapshot(
        DepthSnapshotContract.model_validate(
            {
                "lastUpdateId": 100,
                "bids": [["95000.00", "1.0"]],
                "asks": [["95010.00", "1.0"]],
            }
        )
    )
    assert engine.process_diff(_make_diff(101, 102, bids=[["95001.00", "2.0"]])) is True
    assert engine.last_update_id == 102

    # Drop diff 103..104 -> next diff starts at 105 (gap!)
    ok = engine.process_diff(_make_diff(105, 106, bids=[["95002.00", "1.0"]]))
    assert ok is False
    assert engine.status == SyncStatus.DESYNCHRONIZED
    assert (
        registry.get_sample_value("orderbook_sequence_gaps_total", {"symbol": "BTCUSDT"}) == 1.0
    )

    with pytest.raises(RuntimeError, match="DESYNCHRONIZED"):
        engine.to_gold_snapshot()

    # Resync with fresh REST snapshot
    engine.apply_snapshot(
        DepthSnapshotContract.model_validate(
            {
                "lastUpdateId": 106,
                "bids": [["95002.00", "1.0"]],
                "asks": [["95010.00", "1.0"]],
            }
        )
    )
    assert engine.status == SyncStatus.SYNCHRONIZED
    assert engine.last_update_id == 106
