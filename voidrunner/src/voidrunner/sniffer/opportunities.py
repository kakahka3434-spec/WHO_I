"""Live opportunity logger.

Watches incoming order-book snapshots from every venue, maintains the latest
top-of-book per (venue, symbol), and whenever a hedged-arbitrage window opens
above ``threshold_bps`` between any two venues for the same symbol, appends a
row to a CSV.

Unlike the back-tester, this does NOT simulate trades or apply latency. It is
the pure "scouting" view: how often, on which symbols, and with what depth do
qualifying spreads actually appear in the market.

Each row records both the *naive* top-of-book spread and the *executable*
spread you'd realise after walking 3 levels of depth to fill ``notional_usdt``.
The gap between the two is the slippage cost you'd pay if you tried to take
this window with that notional.

Re-emission is debounced: a window stays "the same opportunity" until either
its spread widens by ``redetect_widen_bps`` from the last logged value or the
spread has dropped below ``threshold_bps`` since the last log.
"""

from __future__ import annotations

import asyncio
import csv
import time
from dataclasses import dataclass
from pathlib import Path

import structlog

from voidrunner.core.types import ExchangeId, OrderBookSnapshot

log = structlog.get_logger()

_FIELDS = [
    "ts_ms",
    "symbol",
    "buy_venue",
    "sell_venue",
    "top_spread_bps",
    "exec_spread_bps_at_notional",
    "buy_top_price",
    "sell_top_price",
    "buy_avg_fill",
    "sell_avg_fill",
    "buy_depth_usdt_top",
    "sell_depth_usdt_top",
    "buy_depth_usdt_3lvl",
    "sell_depth_usdt_3lvl",
    "notional_usdt",
    "buy_book_age_ms",
    "sell_book_age_ms",
]


@dataclass(slots=True, frozen=True)
class OpportunityConfig:
    csv_path: Path
    threshold_bps: float = 20.0
    notional_usdt: float = 150.0
    redetect_widen_bps: float = 3.0
    max_book_age_ms: int = 2_000
    flush_every_n: int = 50


class OpportunityLogger:
    """Maintains latest book per (venue, symbol) and writes opportunities."""

    def __init__(self, config: OpportunityConfig) -> None:
        self.config = config
        self._latest: dict[tuple[ExchangeId, str], OrderBookSnapshot] = {}
        self._last_logged_bps: dict[tuple[str, ExchangeId, ExchangeId], float] = {}
        self._counts = {"observed": 0, "logged": 0}
        self._lock = asyncio.Lock()
        self._csv_handle = None
        self._csv_writer: csv.DictWriter | None = None
        self._buffer: list[dict[str, object]] = []

    def open(self) -> None:
        path = self.config.csv_path
        path.parent.mkdir(parents=True, exist_ok=True)
        new_file = not path.exists()
        self._csv_handle = path.open("a", newline="", encoding="utf-8")
        self._csv_writer = csv.DictWriter(self._csv_handle, fieldnames=_FIELDS)
        if new_file:
            self._csv_writer.writeheader()

    def close(self) -> None:
        self._flush()
        if self._csv_handle is not None:
            self._csv_handle.close()
            self._csv_handle = None
            self._csv_writer = None

    @property
    def stats(self) -> dict[str, int]:
        return dict(self._counts)

    async def push(self, snap: OrderBookSnapshot) -> None:
        if self._csv_writer is None:
            raise RuntimeError("OpportunityLogger.open() must be called first")
        async with self._lock:
            self._latest[(snap.exchange, snap.symbol)] = snap
            self._counts["observed"] += 1
            self._evaluate_symbol(snap.symbol)

    def _evaluate_symbol(self, symbol: str) -> None:
        venues = [v for v in ExchangeId if (v, symbol) in self._latest]
        if len(venues) < 2:
            return
        now_ms = int(time.time() * 1000)
        for buy_venue in venues:
            for sell_venue in venues:
                if buy_venue is sell_venue:
                    continue
                self._maybe_log(symbol, buy_venue, sell_venue, now_ms)

    def _maybe_log(
        self,
        symbol: str,
        buy_venue: ExchangeId,
        sell_venue: ExchangeId,
        now_ms: int,
    ) -> None:
        cfg = self.config
        buy_book = self._latest[(buy_venue, symbol)]
        sell_book = self._latest[(sell_venue, symbol)]
        buy_age = now_ms - buy_book.ts_local_ms
        sell_age = now_ms - sell_book.ts_local_ms
        if buy_age > cfg.max_book_age_ms or sell_age > cfg.max_book_age_ms:
            return
        buy_top = buy_book.best_ask
        sell_top = sell_book.best_bid
        if buy_top is None or sell_top is None or buy_top.price <= 0:
            return
        top_spread_bps = (sell_top.price - buy_top.price) / buy_top.price * 10_000.0
        if top_spread_bps < cfg.threshold_bps:
            # Reset the de-bounce so the next valid window logs again.
            self._last_logged_bps.pop((symbol, buy_venue, sell_venue), None)
            return

        buy_fill = _walk(buy_book.asks[:3], cfg.notional_usdt)
        sell_fill = _walk(sell_book.bids[:3], cfg.notional_usdt)
        if buy_fill is None or sell_fill is None:
            return
        buy_avg, _, buy_top_quote, buy_3l_quote = buy_fill
        sell_avg, _, sell_top_quote, sell_3l_quote = sell_fill
        exec_spread_bps = (sell_avg - buy_avg) / buy_avg * 10_000.0
        if exec_spread_bps < cfg.threshold_bps:
            return

        key = (symbol, buy_venue, sell_venue)
        prev = self._last_logged_bps.get(key)
        if prev is not None and exec_spread_bps - prev < cfg.redetect_widen_bps:
            return
        self._last_logged_bps[key] = exec_spread_bps

        row = {
            "ts_ms": now_ms,
            "symbol": symbol,
            "buy_venue": buy_venue.value,
            "sell_venue": sell_venue.value,
            "top_spread_bps": round(top_spread_bps, 3),
            "exec_spread_bps_at_notional": round(exec_spread_bps, 3),
            "buy_top_price": buy_top.price,
            "sell_top_price": sell_top.price,
            "buy_avg_fill": round(buy_avg, 8),
            "sell_avg_fill": round(sell_avg, 8),
            "buy_depth_usdt_top": round(buy_top_quote, 2),
            "sell_depth_usdt_top": round(sell_top_quote, 2),
            "buy_depth_usdt_3lvl": round(buy_3l_quote, 2),
            "sell_depth_usdt_3lvl": round(sell_3l_quote, 2),
            "notional_usdt": cfg.notional_usdt,
            "buy_book_age_ms": buy_age,
            "sell_book_age_ms": sell_age,
        }
        self._buffer.append(row)
        self._counts["logged"] += 1
        if len(self._buffer) >= cfg.flush_every_n:
            self._flush()

    def _flush(self) -> None:
        if not self._buffer or self._csv_writer is None:
            return
        for row in self._buffer:
            self._csv_writer.writerow(row)
        if self._csv_handle is not None:
            self._csv_handle.flush()
        log.debug("opportunities.flushed", count=len(self._buffer))
        self._buffer.clear()


def _walk(levels, target_quote: float):
    """Walk the book to fill ``target_quote`` USDT.

    Returns ``(avg_price, base_filled, top_level_quote_usdt, three_level_quote_usdt)``
    or ``None`` if visible depth is insufficient.
    """
    if not levels:
        return None
    spent_quote = 0.0
    spent_base = 0.0
    remaining = target_quote
    top_quote = levels[0].price * levels[0].qty if levels else 0.0
    three_quote = sum(lvl.price * lvl.qty for lvl in levels[:3])
    for lvl in levels:
        if lvl.price <= 0 or lvl.qty <= 0:
            continue
        level_quote = lvl.price * lvl.qty
        take_quote = min(level_quote, remaining)
        spent_quote += take_quote
        spent_base += take_quote / lvl.price
        remaining -= take_quote
        if remaining <= 1e-9:
            break
    if remaining > 1e-9 or spent_base <= 0:
        return None
    return spent_quote / spent_base, spent_base, top_quote, three_quote
