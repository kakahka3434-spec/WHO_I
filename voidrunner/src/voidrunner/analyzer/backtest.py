"""Hedged cross-venue arbitrage back-tester.

Given recorded order books for two venues trading the same symbol, this finds
moments where a *hedged* round-trip is profitable.

Model
-----

At time ``t`` we observe the top-of-book on venue A and venue B.

Open leg (taker, FOK assumption): we pay the venue-A ask and we receive the
venue-B bid (or the mirror image). Both fills happen ``latency_ms`` *after*
the signal — this is critical, because the book moves while our packet flies.
We use whatever book existed at ``t + latency_ms`` to simulate the actual fill.

Close leg: we hold the hedge until either
  (a) the spread converges to ``close_spread_bps`` or below, **or**
  (b) ``max_hold_ms`` elapses (we close at market regardless).

Fees and slippage:
  * 4 taker fills per round-trip (open A, open B, close A, close B).
  * Slippage from walking 3 levels of L2 to fill ``notional_usdt``.
  * Spread of the closing book at exit.

Output: a ``polars.DataFrame`` of trades with realised PnL per row.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import polars as pl

from voidrunner.analyzer.loader import load_symbol
from voidrunner.core.fees import DEFAULT_FEES
from voidrunner.core.types import ExchangeId


@dataclass(frozen=True, slots=True)
class BacktestParams:
    notional_usdt: float = 150.0
    open_spread_bps: float = 30.0  # signal threshold (gross spread to enter)
    close_spread_bps: float = 5.0  # exit when hedged spread compresses below this
    latency_ms: int = 100  # round-trip from sniffer host to exchange
    max_hold_ms: int = 30_000  # bail out if we can't unwind in 30s
    cooldown_ms: int = 1_000  # min gap between entries on the same direction
    levels_walked: int = 3


def _join_books(
    a: pl.DataFrame, b: pl.DataFrame, tolerance_ms: int
) -> pl.DataFrame:
    """As-of join two venue books on local timestamp.

    ``a`` is the left timeline; for each row in ``a`` we attach the most recent
    ``b`` row whose timestamp is at most ``tolerance_ms`` older. Rows where no
    match exists are dropped.
    """
    if a.is_empty() or b.is_empty():
        return pl.DataFrame()
    left = a.select(
        [
            pl.col("ts_local_ms").alias("ts"),
            pl.col("bid_price_1").alias("a_bid"),
            pl.col("bid_qty_1").alias("a_bid_q"),
            pl.col("ask_price_1").alias("a_ask"),
            pl.col("ask_qty_1").alias("a_ask_q"),
            pl.col("bid_price_2").alias("a_bid2"),
            pl.col("bid_qty_2").alias("a_bid2_q"),
            pl.col("ask_price_2").alias("a_ask2"),
            pl.col("ask_qty_2").alias("a_ask2_q"),
            pl.col("bid_price_3").alias("a_bid3"),
            pl.col("bid_qty_3").alias("a_bid3_q"),
            pl.col("ask_price_3").alias("a_ask3"),
            pl.col("ask_qty_3").alias("a_ask3_q"),
        ]
    ).sort("ts")
    right = b.select(
        [
            pl.col("ts_local_ms").alias("ts"),
            pl.col("bid_price_1").alias("b_bid"),
            pl.col("bid_qty_1").alias("b_bid_q"),
            pl.col("ask_price_1").alias("b_ask"),
            pl.col("ask_qty_1").alias("b_ask_q"),
            pl.col("bid_price_2").alias("b_bid2"),
            pl.col("bid_qty_2").alias("b_bid2_q"),
            pl.col("ask_price_2").alias("b_ask2"),
            pl.col("ask_qty_2").alias("b_ask2_q"),
            pl.col("bid_price_3").alias("b_bid3"),
            pl.col("bid_qty_3").alias("b_bid3_q"),
            pl.col("ask_price_3").alias("b_ask3"),
            pl.col("ask_qty_3").alias("b_ask3_q"),
        ]
    ).sort("ts")
    return left.join_asof(right, on="ts", strategy="backward", tolerance=tolerance_ms).drop_nulls()


def _walk_book(prices: list[float], qtys: list[float], target_quote: float) -> float | None:
    """Average fill price walking up to ``target_quote`` USDT through the book."""
    spent_quote = 0.0
    spent_base = 0.0
    remaining = target_quote
    for p, q in zip(prices, qtys, strict=True):
        if p is None or q is None or p <= 0 or q <= 0:
            continue
        level_quote = p * q
        take_quote = min(level_quote, remaining)
        spent_quote += take_quote
        spent_base += take_quote / p
        remaining -= take_quote
        if remaining <= 1e-9:
            break
    if remaining > 1e-9 or spent_base <= 0:
        return None
    return spent_quote / spent_base


def _direction_pnl_bps(
    entry_buy_avg: float,
    entry_sell_avg: float,
    exit_sell_avg: float,
    exit_buy_avg: float,
) -> float:
    """Hedged PnL in bps, gross of fees.

    We bought ``notional`` worth on the cheap venue at ``entry_buy_avg`` and
    simultaneously sold the same notional on the rich venue at ``entry_sell_avg``.
    Later we unwind: sell the long at ``exit_sell_avg`` and buy the short at
    ``exit_buy_avg``.

        long_leg_bps = (exit_sell_avg - entry_buy_avg) / entry_buy_avg
        short_leg_bps = (entry_sell_avg - exit_buy_avg) / entry_sell_avg

    Total approx open_spread - close_spread (in relative terms).
    """
    long_pct = (exit_sell_avg - entry_buy_avg) / entry_buy_avg
    short_pct = (entry_sell_avg - exit_buy_avg) / entry_sell_avg
    return (long_pct + short_pct) * 10_000.0


def _round_trip_fees_bps(buy_venue: ExchangeId, sell_venue: ExchangeId) -> float:
    return 2.0 * (DEFAULT_FEES[buy_venue].taker_bps + DEFAULT_FEES[sell_venue].taker_bps)


def simulate_pair(
    venue_a: ExchangeId,
    venue_b: ExchangeId,
    df_a: pl.DataFrame,
    df_b: pl.DataFrame,
    params: BacktestParams,
) -> pl.DataFrame:
    """Find and simulate hedged trades between venues A and B for one symbol.

    We test both directions:
      * BUY on A, SELL on B  (when ``B_bid > A_ask`` by enough)
      * BUY on B, SELL on A  (mirror)
    """
    joined = _join_books(df_a, df_b, tolerance_ms=500)
    if joined.is_empty():
        return pl.DataFrame()

    # Add lagged columns representing the *future* book at t+latency (entry
    # fill) and at exit candidate times. We use a self join_asof on ts shifted
    # forward to grab the row that arrived ``latency_ms`` later.
    rows = joined.to_dicts()
    n = len(rows)
    if n < 2:
        return pl.DataFrame()

    fees_bps = _round_trip_fees_bps(venue_a, venue_b)
    notional = params.notional_usdt

    trades: list[dict[str, object]] = []
    last_entry_ts: dict[str, int] = {"AB": -10**18, "BA": -10**18}

    # Helper to find the row index >= a given timestamp, using a forward scan.
    # The data is naturally time-ordered so a moving cursor is O(n) total.
    def find_idx(start: int, ts_target: int) -> int:
        i = start
        while i < n and rows[i]["ts"] < ts_target:
            i += 1
        return i

    for i in range(n):
        r = rows[i]
        ts = int(r["ts"])

        # Direction AB: buy on A (pay A.ask), sell on B (receive B.bid).
        # Profitable signal when B.bid > A.ask by open_spread_bps.
        a_ask = r["a_ask"]
        b_bid = r["b_bid"]
        if a_ask and b_bid:
            gross_bps_ab = (b_bid - a_ask) / a_ask * 10_000.0
            if gross_bps_ab >= params.open_spread_bps and ts - last_entry_ts["AB"] >= params.cooldown_ms:
                trade = _try_trade(
                    direction="AB",
                    rows=rows,
                    i=i,
                    venue_a=venue_a,
                    venue_b=venue_b,
                    fees_bps=fees_bps,
                    notional=notional,
                    params=params,
                    find_idx=find_idx,
                )
                if trade is not None:
                    trades.append(trade)
                    last_entry_ts["AB"] = ts

        # Direction BA: buy on B (pay B.ask), sell on A (receive A.bid).
        b_ask = r["b_ask"]
        a_bid = r["a_bid"]
        if b_ask and a_bid:
            gross_bps_ba = (a_bid - b_ask) / b_ask * 10_000.0
            if gross_bps_ba >= params.open_spread_bps and ts - last_entry_ts["BA"] >= params.cooldown_ms:
                trade = _try_trade(
                    direction="BA",
                    rows=rows,
                    i=i,
                    venue_a=venue_a,
                    venue_b=venue_b,
                    fees_bps=fees_bps,
                    notional=notional,
                    params=params,
                    find_idx=find_idx,
                )
                if trade is not None:
                    trades.append(trade)
                    last_entry_ts["BA"] = ts

    if not trades:
        return pl.DataFrame()
    return pl.DataFrame(trades)


def _try_trade(
    *,
    direction: str,
    rows: list[dict[str, object]],
    i: int,
    venue_a: ExchangeId,
    venue_b: ExchangeId,
    fees_bps: float,
    notional: float,
    params: BacktestParams,
    find_idx,
) -> dict[str, object] | None:
    """Simulate one hedged round-trip starting at rows[i].

    Returns None if either leg cannot be filled with the visible top-3 levels.
    """
    n = len(rows)
    ts0 = int(rows[i]["ts"])
    entry_idx = find_idx(i, ts0 + params.latency_ms)
    if entry_idx >= n:
        return None
    entry = rows[entry_idx]

    if direction == "AB":
        buy_venue, sell_venue = venue_a, venue_b
        buy_prices = [entry.get("a_ask"), entry.get("a_ask2"), entry.get("a_ask3")]
        buy_qtys = [entry.get("a_ask_q"), entry.get("a_ask2_q"), entry.get("a_ask3_q")]
        sell_prices = [entry.get("b_bid"), entry.get("b_bid2"), entry.get("b_bid3")]
        sell_qtys = [entry.get("b_bid_q"), entry.get("b_bid2_q"), entry.get("b_bid3_q")]
    else:  # BA
        buy_venue, sell_venue = venue_b, venue_a
        buy_prices = [entry.get("b_ask"), entry.get("b_ask2"), entry.get("b_ask3")]
        buy_qtys = [entry.get("b_ask_q"), entry.get("b_ask2_q"), entry.get("b_ask3_q")]
        sell_prices = [entry.get("a_bid"), entry.get("a_bid2"), entry.get("a_bid3")]
        sell_qtys = [entry.get("a_bid_q"), entry.get("a_bid2_q"), entry.get("a_bid3_q")]

    entry_buy_avg = _walk_book(buy_prices, buy_qtys, notional)
    entry_sell_avg = _walk_book(sell_prices, sell_qtys, notional)
    if entry_buy_avg is None or entry_sell_avg is None:
        return None

    realised_open_bps = (entry_sell_avg - entry_buy_avg) / entry_buy_avg * 10_000.0

    # Walk forward looking for a moment where the close-spread is small.
    deadline = ts0 + params.max_hold_ms
    j = entry_idx
    exit_idx = None
    while j < n and int(rows[j]["ts"]) <= deadline:
        rj = rows[j]
        if direction == "AB":
            cur_close = (rj["b_bid"] - rj["a_ask"]) / rj["a_ask"] * 10_000.0 if rj["b_bid"] and rj["a_ask"] else None
        else:
            cur_close = (rj["a_bid"] - rj["b_ask"]) / rj["b_ask"] * 10_000.0 if rj["a_bid"] and rj["b_ask"] else None
        if cur_close is not None and cur_close <= params.close_spread_bps:
            exit_idx = j
            break
        j += 1
    if exit_idx is None:
        exit_idx = min(j, n - 1)
    ex = rows[exit_idx]

    if direction == "AB":
        # Close: sell our long on A (hit A.bid), buy back our short on B (lift B.ask).
        ex_sell_prices = [ex.get("a_bid"), ex.get("a_bid2"), ex.get("a_bid3")]
        ex_sell_qtys = [ex.get("a_bid_q"), ex.get("a_bid2_q"), ex.get("a_bid3_q")]
        ex_buy_prices = [ex.get("b_ask"), ex.get("b_ask2"), ex.get("b_ask3")]
        ex_buy_qtys = [ex.get("b_ask_q"), ex.get("b_ask2_q"), ex.get("b_ask3_q")]
    else:
        ex_sell_prices = [ex.get("b_bid"), ex.get("b_bid2"), ex.get("b_bid3")]
        ex_sell_qtys = [ex.get("b_bid_q"), ex.get("b_bid2_q"), ex.get("b_bid3_q")]
        ex_buy_prices = [ex.get("a_ask"), ex.get("a_ask2"), ex.get("a_ask3")]
        ex_buy_qtys = [ex.get("a_ask_q"), ex.get("a_ask2_q"), ex.get("a_ask3_q")]

    exit_sell_avg = _walk_book(ex_sell_prices, ex_sell_qtys, notional)
    exit_buy_avg = _walk_book(ex_buy_prices, ex_buy_qtys, notional)
    if exit_sell_avg is None or exit_buy_avg is None:
        return None

    gross_bps = _direction_pnl_bps(
        entry_buy_avg=entry_buy_avg,
        entry_sell_avg=entry_sell_avg,
        exit_sell_avg=exit_sell_avg,
        exit_buy_avg=exit_buy_avg,
    )
    net_bps = gross_bps - fees_bps
    pnl_usdt = net_bps / 10_000.0 * notional

    return {
        "direction": direction,
        "buy_venue": str(buy_venue),
        "sell_venue": str(sell_venue),
        "ts_signal": ts0,
        "ts_entry": int(entry["ts"]),
        "ts_exit": int(ex["ts"]),
        "hold_ms": int(ex["ts"]) - ts0,
        "open_spread_bps_quoted": (
            (rows[i]["b_bid"] - rows[i]["a_ask"]) / rows[i]["a_ask"] * 10_000.0
            if direction == "AB"
            else (rows[i]["a_bid"] - rows[i]["b_ask"]) / rows[i]["b_ask"] * 10_000.0
        ),
        "open_spread_bps_realised": realised_open_bps,
        "gross_pnl_bps": gross_bps,
        "fees_bps": fees_bps,
        "net_pnl_bps": net_bps,
        "pnl_usdt": pnl_usdt,
        "notional_usdt": notional,
    }


def run_symbol(
    data_dir: Path,
    symbol: str,
    venue_pairs: list[tuple[ExchangeId, ExchangeId]],
    params: BacktestParams,
) -> pl.DataFrame:
    frames: list[pl.DataFrame] = []
    cache: dict[ExchangeId, pl.DataFrame] = {}
    for va, vb in venue_pairs:
        if va not in cache:
            cache[va] = load_symbol(data_dir, va.value, symbol)
        if vb not in cache:
            cache[vb] = load_symbol(data_dir, vb.value, symbol)
        df_a, df_b = cache[va], cache[vb]
        if df_a.is_empty() or df_b.is_empty():
            continue
        trades = simulate_pair(va, vb, df_a, df_b, params)
        if trades.is_empty():
            continue
        trades = trades.with_columns(
            pl.lit(symbol).alias("symbol"),
            pl.lit(f"{va.value}__{vb.value}").alias("venue_pair"),
        )
        frames.append(trades)
    if not frames:
        return pl.DataFrame()
    return pl.concat(frames, how="vertical_relaxed")


DEFAULT_VENUE_PAIRS: list[tuple[ExchangeId, ExchangeId]] = [
    (ExchangeId.BINANCE_SPOT, ExchangeId.MEXC_SPOT),
    (ExchangeId.BINANCE_SPOT, ExchangeId.MEXC_PERP),
    (ExchangeId.BINANCE_PERP, ExchangeId.MEXC_SPOT),
    (ExchangeId.BINANCE_PERP, ExchangeId.MEXC_PERP),
    (ExchangeId.BINANCE_SPOT, ExchangeId.BINANCE_PERP),
    (ExchangeId.MEXC_SPOT, ExchangeId.MEXC_PERP),
]
