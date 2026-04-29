"""Per-venue fee model used by the analyzer.

Numbers reflect the public fee schedule as of late 2025 and the 0% spot-maker
promo MEXC has been running on most pairs. Rebates from BNB / MX token holdings
are deliberately ignored — we want a *conservative* baseline.

If you want to tweak fees per pair, override via :class:`FeeOverride`.
"""

from __future__ import annotations

from dataclasses import dataclass

from voidrunner.core.types import ExchangeId


@dataclass(frozen=True, slots=True)
class FeeSchedule:
    maker_bps: float  # basis points (1 bp = 0.01%)
    taker_bps: float


# Conservative defaults. Override per-symbol if you know better.
DEFAULT_FEES: dict[ExchangeId, FeeSchedule] = {
    ExchangeId.BINANCE_SPOT: FeeSchedule(maker_bps=10.0, taker_bps=10.0),
    ExchangeId.BINANCE_PERP: FeeSchedule(maker_bps=2.0, taker_bps=5.0),
    # MEXC spot promo: many pairs are 0/0 maker/taker. Use a tiny taker fee
    # to stay honest about the pairs that aren't on the promo.
    ExchangeId.MEXC_SPOT: FeeSchedule(maker_bps=0.0, taker_bps=5.0),
    ExchangeId.MEXC_PERP: FeeSchedule(maker_bps=0.0, taker_bps=2.0),
}


def round_trip_taker_bps(buy_venue: ExchangeId, sell_venue: ExchangeId) -> float:
    """Total fee in bps for a hedged round-trip (open + close, both legs taker)."""
    open_cost = DEFAULT_FEES[buy_venue].taker_bps + DEFAULT_FEES[sell_venue].taker_bps
    close_cost = open_cost  # symmetric: close requires another taker fill on each leg
    return open_cost + close_cost
