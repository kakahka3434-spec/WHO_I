# Apex VoidRunner — full strategy specification

This document captures the **target end-state** of the bot. It is split into
three phases. Phase 1 (this repo's `sniff` + `analyze` commands) is shipped.
Phase 2 and Phase 3 are gated on Phase 1 producing a positive expected PnL
on a multi-day recording.

## Phase 1 — Measurement (DONE)

Goal: prove or disprove that hedge-spread arbitrage between Binance and MEXC
has a positive expected value at the parameters we plan to trade with.

Done:
* L2 order-book WebSocket sniffer for Binance Spot, Binance USDT-M Perp,
  MEXC Spot (protobuf), MEXC Perp.
* Parquet recorder with hourly rotation per venue+symbol.
* Hedged-spread back-tester:
  - cross-venue as-of join with 500 ms tolerance,
  - 3-level L2 fill walk for `notional_usdt`,
  - configurable network latency injected at fill time,
  - 4-taker round-trip fee model,
  - exit on spread convergence or `max_hold_ms`.
* Markdown report with PnL by venue pair and symbol.

Acceptance for moving to Phase 2: ≥24 h of recorded data on ≥20 symbols
showing **net positive PnL after fees** at sane parameters
(`open_bps≥20`, `close_bps≤5`, `latency_ms≥100`).

## Phase 2 — Paper trader (TODO)

Goal: validate that the back-tester's fill assumptions hold against live
order flow.

Architecture:
* Reuses the Phase 1 sniffer for live L2 data.
* Adds a `paper_engine` that, when a signal fires, *records* a virtual fill
  using the next published trade or book update (whichever happens first
  after our simulated latency).
* Emits the same trade rows the back-tester does, plus per-fill diagnostics
  (`requote_count`, `time_to_fill_ms`, `slippage_bps_vs_signal`).

User-specified modules to fold in here:

### 2.0 Dual-notional simulation (sanity gate before live)

Before the user funds the bot from $10 → $150, the paper trader runs **two
parallel simulations on the same signal stream**: one at $10 notional, one at
$150. The slippage difference between them is the honest preview of how much
edge the user loses going from "test on minimums" to real size. If $10 PnL
divided by $150 PnL exceeds 1.5×, the bot refuses to scale up and tells the
user the smaller-size results are misleading.

### 2.1 Delta-Neutral Execution
* Both legs are dispatched in a single `asyncio.gather(...)` so the wire
  send happens within microseconds of each other.
* If one leg fills and the other is rejected (FOK miss / partial), the
  engine **immediately** reverses the unhedged side at market and books the
  loss, instead of trying to "wait it out" naked. We log this as a
  `failed_hedge` row so we can quantify the failure rate later.
* If both legs partial-fill, we true up the smaller leg with a marketable
  limit posted one tick across the touch (still IOC).

### 2.2 Toxic Flow filter
A signal is **rejected** when any of the below is true:
* the cheap-side venue has the symbol's deposit OR withdrawal disabled
  (probed via REST every 60 s and cached),
* the cheap-side `last_trade_age_ms > 10_000` (stale book — MEXC
  occasionally renders prices that no recent trade has confirmed),
* the spread is > 200 bps (genuine arbs at retail depth never go this
  wide; the only times they do are listing/halt events that we don't want
  to be on the wrong side of),
* the listing on either venue is < 24 h old (early listings have wild
  imbalances that punish the second leg).

### 2.3 Smart Rebalance
Goal: never withdraw funds across the chain. Capital re-equalises by waiting
for *opposite-direction* opportunities.
* Each venue+asset has a target inventory band (e.g. ±25 % of starting).
* When an inventory drifts outside the band, the signal threshold for the
  *re-balancing direction* is loosened by a configurable amount
  (`rebalance_bps_concession`, default 10 bps), making it slightly easier
  to enter trades that move inventory back where it belongs.
* If the band is breached for >`rebalance_max_wait_min` (default 60 min),
  the engine pauses entry signals for that symbol until balance is restored.

### 2.4 Anti-Ban / Human-Centric pacing
* Random jitter 10–80 ms between leg dispatches (purely cosmetic against
  pattern detection — does **not** make signals more reliable).
* Limit-order ladder for non-arb fills (rebalance, position close on
  timeout) instead of always taking the touch.
* Strictly WebSocket for market data; REST only for account/balance polling
  and that happens at most once per 5 s with exponential back-off on 429.
* Per-API-key request-budgeting — never use more than 70 % of the
  documented limit so that brief bursts cannot trip rate limits.

### 2.5 MEXC Lag check
* For every quote we use to enter, we verify
  `now - last_trade_ts < 5_000 ms`.
* We also compare the MEXC mid against a 5-second EMA of the Binance mid;
  if the discrepancy exceeds 5×ATR(1m), we treat it as MEXC lagging the
  market rather than a genuine arb and skip.

## Phase 3 — Production execution (TODO)

Only built once Phase 2 confirms paper PnL and Phase 2's measured slippage
is within 30 % of the back-tester's slippage model.

Architecture:
* Latency-critical path moves to Rust (Tokio + Tungstenite + REST via
  hyper). Python keeps oversight, accounting, alerting.
* Two redundant REST endpoints per venue with automatic failover.
* Per-venue circuit breaker: if the bot opens N losing trades in a row, or
  realised PnL drifts > X bps from expected over a rolling window, **stop
  trading**, page the operator, dump the full state to disk.

Liquidation safety on perp legs:
* Bot never uses more than `max_leverage` (default 3×) on the perp leg.
* `min_margin_buffer` (default 35 %) of the initial USDT collateral must
  remain free at all times. If a price move takes us below this, the
  perp leg is closed first, then the spot leg, in that order.
* `kill_price` is computed for every open hedge. If the venue's last trade
  ever crosses this price, both legs close at market regardless of spread.

Audit and compliance:
* Every trade attempt — including rejections — is recorded to parquet with
  the full L2 snapshot of both venues at signal time. Used for ex-post
  attribution of PnL into "true edge", "execution cost", "adverse
  selection".
* Daily auto-generated equity curve, win-rate, and slippage histogram.

## Risk register (kept honest)

| Risk | Mitigation | Residual |
|---|---|---|
| Failed hedge (one leg rejects) | Reverse unhedged side immediately | small loss per occurrence; rate must stay <2% of attempts to be viable |
| Funding payment on perp | Prefer holds < 60 s; widen `close_bps` if funding drifts negative | medium |
| MEXC API shadow-ban | Per-key budgeting + multiple keys + rate jitter | unknowable until measured |
| Sudden delisting / chain halt | Toxic Flow filter | medium — cannot be eliminated |
| Liquidation cascade on perp | leverage cap + margin buffer | small but tail-heavy |
| KYC freeze (residential proxies, etc.) | **Do not use proxies under different KYC.** Trade only from the IP region matching the account's KYC. | small if respected |

The original specification proposed **residential proxies under the KYC
country** — this is a policy violation on both Binance and MEXC and risks
account freeze (we have seen multiple cases of 5-figure deposits frozen for
exactly this). We deliberately do **not** implement it. The supported
solution is to deploy the bot on a VPS in a region matching the account's
KYC country (Frankfurt / Amsterdam / Singapore / Tokyo etc.). This delivers
the same "IP origin" outcome with zero TOS risk.
