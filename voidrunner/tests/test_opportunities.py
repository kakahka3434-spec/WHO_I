import asyncio
import csv
from pathlib import Path

import pytest

from voidrunner.core.types import ExchangeId, OrderBookLevel, OrderBookSnapshot
from voidrunner.sniffer.opportunities import OpportunityConfig, OpportunityLogger


def _book(
    venue: ExchangeId,
    symbol: str,
    ts_ms: int,
    bid: float,
    ask: float,
    qty: float = 10.0,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=venue,
        symbol=symbol,
        ts_local_ms=ts_ms,
        ts_exchange_ms=ts_ms,
        bids=[OrderBookLevel(bid - i * 0.01, qty) for i in range(5)],
        asks=[OrderBookLevel(ask + i * 0.01, qty) for i in range(5)],
    )


@pytest.mark.asyncio
async def test_opportunity_logger_writes_window_above_threshold(tmp_path: Path) -> None:
    csv_path = tmp_path / "opps.csv"
    logger = OpportunityLogger(
        OpportunityConfig(csv_path=csv_path, threshold_bps=10.0, notional_usdt=150.0)
    )
    logger.open()

    # Bin perp ask=100, MEXC spot bid=100.5  → ~50 bps spread (well above 10).
    import time

    now = int(time.time() * 1000)
    await logger.push(_book(ExchangeId.BINANCE_PERP, "BTC/USDT", now, bid=99.99, ask=100.00))
    await logger.push(_book(ExchangeId.MEXC_SPOT, "BTC/USDT", now, bid=100.50, ask=100.51))
    logger.close()

    rows = list(csv.DictReader(csv_path.open()))
    assert len(rows) >= 1
    row = rows[0]
    assert row["symbol"] == "BTC/USDT"
    # buy on the cheap-ask side (Binance perp), sell on rich-bid side (MEXC spot).
    assert row["buy_venue"] == "binance_perp"
    assert row["sell_venue"] == "mexc_spot"
    assert float(row["top_spread_bps"]) > 10.0


@pytest.mark.asyncio
async def test_opportunity_logger_skips_below_threshold(tmp_path: Path) -> None:
    csv_path = tmp_path / "opps.csv"
    logger = OpportunityLogger(
        OpportunityConfig(csv_path=csv_path, threshold_bps=100.0, notional_usdt=150.0)
    )
    logger.open()
    import time

    now = int(time.time() * 1000)
    await logger.push(_book(ExchangeId.BINANCE_PERP, "BTC/USDT", now, bid=99.99, ask=100.00))
    await logger.push(_book(ExchangeId.MEXC_SPOT, "BTC/USDT", now, bid=100.10, ask=100.11))
    logger.close()
    # 10 bps spread, threshold is 100 → no rows (only header).
    rows = list(csv.DictReader(csv_path.open()))
    assert rows == []


@pytest.mark.asyncio
async def test_opportunity_logger_debounces_repeated_windows(tmp_path: Path) -> None:
    csv_path = tmp_path / "opps.csv"
    logger = OpportunityLogger(
        OpportunityConfig(
            csv_path=csv_path,
            threshold_bps=10.0,
            notional_usdt=150.0,
            redetect_widen_bps=5.0,
        )
    )
    logger.open()
    import time

    now = int(time.time() * 1000)
    # Two updates with effectively the same spread → only one row.
    for i in range(3):
        await logger.push(_book(ExchangeId.BINANCE_PERP, "BTC/USDT", now + i, bid=99.99, ask=100.00))
        await logger.push(_book(ExchangeId.MEXC_SPOT, "BTC/USDT", now + i, bid=100.50, ask=100.51))
    logger.close()
    rows = list(csv.DictReader(csv_path.open()))
    assert len(rows) == 1
