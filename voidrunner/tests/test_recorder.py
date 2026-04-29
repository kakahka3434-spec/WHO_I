import asyncio
from pathlib import Path

import polars as pl
import pytest

from voidrunner.core.types import ExchangeId, OrderBookLevel, OrderBookSnapshot
from voidrunner.sniffer.recorder import ParquetRecorder


def _snap(exchange: ExchangeId, symbol: str, ts: int, base_price: float) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=exchange,
        symbol=symbol,
        ts_local_ms=ts,
        ts_exchange_ms=ts - 5,
        bids=[OrderBookLevel(base_price - i * 0.5, 1.0) for i in range(5)],
        asks=[OrderBookLevel(base_price + 0.5 + i * 0.5, 1.0) for i in range(5)],
    )


@pytest.mark.asyncio
async def test_recorder_writes_and_reads_round_trip(tmp_path: Path) -> None:
    rec = ParquetRecorder(tmp_path, flush_rows=2, flush_seconds=999.0)
    await rec.push(_snap(ExchangeId.BINANCE_SPOT, "BTC/USDT", 1, 50_000.0))
    await rec.push(_snap(ExchangeId.BINANCE_SPOT, "BTC/USDT", 2, 50_001.0))
    await rec.flush_all()
    files = list((tmp_path / "binance_spot" / "BTC_USDT").glob("*.parquet"))
    assert files, "expected at least one parquet file"
    df = pl.read_parquet(files[0])
    assert len(df) == 2
    assert df["ts_local_ms"].to_list() == [1, 2]
    assert df["bid_price_1"][0] == 50_000.0


@pytest.mark.asyncio
async def test_recorder_keeps_appending_within_same_hour(tmp_path: Path) -> None:
    rec = ParquetRecorder(tmp_path)
    snaps = [_snap(ExchangeId.MEXC_SPOT, "ETH/USDT", t, 3000.0) for t in range(1, 4)]
    await asyncio.gather(*(rec.push(s) for s in snaps))
    await rec.flush_all()
    df = pl.read_parquet(next((tmp_path / "mexc_spot" / "ETH_USDT").glob("*.parquet")))
    assert len(df) == 3
