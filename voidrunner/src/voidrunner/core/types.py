"""Core domain types shared across the project.

All prices and quantities are stored as plain ``float`` for downstream numeric
work (numpy / polars). Where exact-decimal accounting matters we will convert
back from the original string representation supplied by the exchange.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Self


class ExchangeId(StrEnum):
    BINANCE_SPOT = "binance_spot"
    BINANCE_PERP = "binance_perp"
    MEXC_SPOT = "mexc_spot"
    MEXC_PERP = "mexc_perp"

    @property
    def is_perp(self) -> bool:
        return self in (ExchangeId.BINANCE_PERP, ExchangeId.MEXC_PERP)

    @property
    def venue(self) -> str:
        """Underlying exchange (binance / mexc), regardless of spot vs perp."""
        return self.value.split("_", 1)[0]


@dataclass(slots=True, frozen=True)
class OrderBookLevel:
    price: float
    qty: float


@dataclass(slots=True)
class OrderBookSnapshot:
    """Top-of-book snapshot from a single exchange / symbol.

    ``ts_local_ms`` is the local receive timestamp (clock of the sniffer host),
    used as the canonical time axis for cross-exchange alignment.
    ``ts_exchange_ms`` is the timestamp the exchange put on the message (when
    available); useful for measuring per-venue propagation delay but should
    NOT be used for cross-venue alignment because the two clocks drift.
    """

    exchange: ExchangeId
    symbol: str  # normalised, e.g. "BTC/USDT"
    ts_local_ms: int
    ts_exchange_ms: int | None
    bids: list[OrderBookLevel] = field(default_factory=list)
    asks: list[OrderBookLevel] = field(default_factory=list)

    @property
    def best_bid(self) -> OrderBookLevel | None:
        return self.bids[0] if self.bids else None

    @property
    def best_ask(self) -> OrderBookLevel | None:
        return self.asks[0] if self.asks else None

    @property
    def mid(self) -> float | None:
        b, a = self.best_bid, self.best_ask
        if b is None or a is None:
            return None
        return (b.price + a.price) / 2.0

    def fill_cost(self, side: str, target_quote: float) -> tuple[float, float] | None:
        """Walk the book to fill ``target_quote`` USDT worth.

        Returns ``(avg_price, filled_quote)``. If the visible depth is
        insufficient, returns ``None``.
        """
        levels = self.asks if side == "buy" else self.bids
        if not levels:
            return None
        spent_quote = 0.0
        spent_base = 0.0
        remaining = target_quote
        for lvl in levels:
            level_quote = lvl.price * lvl.qty
            take_quote = min(level_quote, remaining)
            take_base = take_quote / lvl.price
            spent_quote += take_quote
            spent_base += take_base
            remaining -= take_quote
            if remaining <= 1e-9:
                break
        if remaining > 1e-9 or spent_base <= 0:
            return None
        return spent_quote / spent_base, spent_quote

    def with_levels(self, bids: list[OrderBookLevel], asks: list[OrderBookLevel]) -> Self:
        self.bids = bids
        self.asks = asks
        return self
