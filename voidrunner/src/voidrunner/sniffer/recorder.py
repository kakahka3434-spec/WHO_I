"""Streaming parquet recorder for order-book snapshots.

The recorder buffers snapshots in memory and flushes whenever the buffer
exceeds ``flush_rows`` or ``flush_seconds`` elapses. Each rotation produces a
new parquet file under ``out_dir/<exchange>/<symbol>/<unix_hour>.parquet``.

Schema (per row):
    ts_local_ms       : int64   — sniffer-host receive time (canonical axis)
    ts_exchange_ms    : int64?  — exchange-supplied event time, may be null
    exchange          : str
    symbol            : str
    bid_price_1..5    : float64
    bid_qty_1..5      : float64
    ask_price_1..5    : float64
    ask_qty_1..5      : float64
"""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from pathlib import Path
from typing import Final

import polars as pl
import structlog

from voidrunner.core.types import ExchangeId, OrderBookSnapshot

log = structlog.get_logger()

_LEVELS: Final[int] = 5

_SCHEMA: dict[str, type[pl.DataType] | pl.DataType] = {
    "ts_local_ms": pl.Int64,
    "ts_exchange_ms": pl.Int64,
    "exchange": pl.Utf8,
    "symbol": pl.Utf8,
    **{f"bid_price_{i}": pl.Float64 for i in range(1, _LEVELS + 1)},
    **{f"bid_qty_{i}": pl.Float64 for i in range(1, _LEVELS + 1)},
    **{f"ask_price_{i}": pl.Float64 for i in range(1, _LEVELS + 1)},
    **{f"ask_qty_{i}": pl.Float64 for i in range(1, _LEVELS + 1)},
}


def snapshot_to_row(s: OrderBookSnapshot) -> dict[str, object]:
    row: dict[str, object] = {
        "ts_local_ms": s.ts_local_ms,
        "ts_exchange_ms": s.ts_exchange_ms,
        "exchange": s.exchange.value,
        "symbol": s.symbol,
    }
    for i in range(1, _LEVELS + 1):
        bid = s.bids[i - 1] if i - 1 < len(s.bids) else None
        ask = s.asks[i - 1] if i - 1 < len(s.asks) else None
        row[f"bid_price_{i}"] = bid.price if bid else None
        row[f"bid_qty_{i}"] = bid.qty if bid else None
        row[f"ask_price_{i}"] = ask.price if ask else None
        row[f"ask_qty_{i}"] = ask.qty if ask else None
    return row


class ParquetRecorder:
    def __init__(
        self,
        out_dir: Path,
        flush_rows: int = 5_000,
        flush_seconds: float = 30.0,
    ) -> None:
        self.out_dir = out_dir
        self.flush_rows = flush_rows
        self.flush_seconds = flush_seconds
        self._buffers: dict[tuple[ExchangeId, str], list[dict[str, object]]] = defaultdict(list)
        self._last_flush: dict[tuple[ExchangeId, str], float] = defaultdict(time.time)
        self._lock = asyncio.Lock()
        self.total_rows = 0

    async def push(self, snap: OrderBookSnapshot) -> None:
        key = (snap.exchange, snap.symbol)
        row = snapshot_to_row(snap)
        async with self._lock:
            buf = self._buffers[key]
            buf.append(row)
            should_flush = (
                len(buf) >= self.flush_rows
                or (time.time() - self._last_flush[key]) >= self.flush_seconds
            )
            if should_flush:
                await self._flush_locked(key)

    async def flush_all(self) -> None:
        async with self._lock:
            for key in list(self._buffers.keys()):
                await self._flush_locked(key)

    async def _flush_locked(self, key: tuple[ExchangeId, str]) -> None:
        buf = self._buffers[key]
        if not buf:
            return
        exchange, symbol = key
        unix_hour = int(time.time() // 3600)
        safe_sym = symbol.replace("/", "_")
        path = self.out_dir / exchange.value / safe_sym
        path.mkdir(parents=True, exist_ok=True)
        target = path / f"{unix_hour}.parquet"
        df = pl.DataFrame(buf, schema=_SCHEMA)
        if target.exists():
            existing = pl.read_parquet(target)
            df = pl.concat([existing, df], how="vertical_relaxed")
        df.write_parquet(target, compression="zstd")
        self.total_rows += len(buf)
        log.debug(
            "recorder.flush",
            exchange=exchange.value,
            symbol=symbol,
            rows=len(buf),
            target=str(target),
            total=self.total_rows,
        )
        buf.clear()
        self._last_flush[key] = time.time()
