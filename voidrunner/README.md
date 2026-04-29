# VoidRunner

A research toolkit for measuring whether **hedged cross-exchange arbitrage**
between Binance and MEXC (spot **and** USDT-M perp) is real or a mirage.

It does **NOT** trade with real money. It records the order books from both
venues over WebSocket, then runs a back-test that simulates the only strategy
that has any chance of working at retail size:

> simultaneously open a long on the cheap venue and a short on the rich
> venue, hold until the spread converges, and unwind both legs.

If a 24-hour recording shows non-trivial expected PnL **after fees, latency,
slippage, and realistic spread compression**, then it is worth building the
execution layer. If it doesn't, you've saved your deposit.

## Why the "buy here / withdraw / sell there" plan does not work

Cross-chain transfers take 30 seconds to several minutes. Arbitrage windows
on Binance / MEXC close in **50–500 ms** (HFT shops on co-located servers
eat them). By the time your funds land on the other venue, the spread is
gone. This was the model in the original "VoidRunner Arbitrage Core"
specification and it is **not viable**.

The hedged model side-steps this by keeping inventory on both venues at all
times and converging the spread instead of physically moving the asset.

## Architecture

```
                ┌──────────────────────────┐
                │   voidrunner sniff       │
                │ ┌──────────────────────┐ │
                │ │ Binance spot (JSON)  │ │
                │ │ Binance perp (JSON)  │ │
                │ │ MEXC spot (protobuf) │ │
                │ │ MEXC perp (JSON)     │ │
                │ └──────────────────────┘ │
                │     async gather         │
                │           │              │
                │     ParquetRecorder      │
                └───────────┼──────────────┘
                            ▼
              data/raw/<venue>/<symbol>/<hour>.parquet

                ┌──────────────────────────┐
                │   voidrunner analyze     │
                │ ┌──────────────────────┐ │
                │ │ as-of join L2 books  │ │
                │ │ walk depth for fill  │ │
                │ │ apply latency_ms     │ │
                │ │ simulate hedge cycle │ │
                │ └──────────────────────┘ │
                │           │              │
                │     reports/*.md         │
                └──────────────────────────┘
```

## Usage

```bash
# Install (uv recommended)
uv sync

# Smoke test: 60s recording, narrow universe
uv run voidrunner sniff -d data/smoke -t 60 --symbols BTC/USDT,ETH/USDT,SOL/USDT

# Full overnight recording (all 4 venues, 30 default symbols)
uv run voidrunner sniff -d data/raw -t 86400

# Inspect what was captured
uv run voidrunner universe -d data/raw

# Run the back-test with default thresholds (open ≥30bps, close ≤5bps)
uv run voidrunner analyze -d data/raw -o reports/run1.md --trades-csv reports/run1.csv

# Tweak: tighter signals, longer hold
uv run voidrunner analyze -d data/raw --open-bps 15 --close-bps 3 --max-hold-ms 60000
```

## Region note

`stream.binance.com` (Binance spot WS) returns **HTTP 451** from US-region
clouds. If your sniffer host is in such a region, run from a VPS in
`ap-northeast-1` (Tokyo), `eu-west-1` (Ireland), or any non-US region. MEXC
and Binance USDT-M futures (`fstream.binance.com`) work from anywhere.

## What the back-test models honestly

| Effect | Modelled? | Notes |
|---|---|---|
| Cross-venue mid spread | yes | as-of joined L2 with 500ms tolerance |
| Walking 3 levels of depth | yes | when top level is too thin, average up |
| Round-trip taker fees | yes | 4 fills per trade (open + close, both legs) |
| Network latency to fills | yes | configurable `--latency-ms`, defaults 100ms |
| Spread compression while holding | yes | exit on `close_spread_bps` or `max_hold_ms` |
| Cooldown between entries | yes | avoids stacking when a venue lags persistently |
| Funding payments on perp | **no** | only matters if hold > a few minutes |
| FOK rejections / partial fills | **no** | optimistic — production will be worse |
| MEXC shadow-bans | **no** | real, but not measurable from public data |

That last column is why a positive paper PnL is a **necessary but not
sufficient** condition for going live. Real execution always underperforms
the paper number — by how much depends on the venue and how aggressively you
poke at its rate limits.

## Realistic expectations

Forget claims of +30%/day. Real hedge-spread arb on retail venues runs on
1–10 bps net edge per trade with hold times of seconds. The honest range
once your bot is fully tuned is roughly:

| Scenario | Daily PnL on $300 |
|---|---|
| Edge does not survive fees | **negative**, slow bleed |
| Marginal edge | $0–3, mostly noise |
| Real but small edge | $1–10 |
| Hot market with lots of momentum bursts | $10–30 |
| You found something nobody else has | unlikely on these two venues |

Use this toolkit to figure out which row you're actually in **before** you
fund the bot.

## Project layout

```
src/voidrunner/
  core/          types, symbol normalisation, fee model
  exchanges/     async WS feeds (binance spot+perp, mexc spot+perp)
  sniffer/       parquet recorder + supervising runner
  analyzer/      L2-aware back-tester + markdown report writer
  cli/           typer entry point
tests/           unit tests for fill walking, normalisation, recorder
```

## Status

Stage 1 of 3:
1. **Done — sniffer + back-tester.** This repo.
2. Pending — paper trading runtime that places ghost orders against live WS,
   measures simulated fills against actual subsequent prints.
3. Pending — production execution with FOK/IOC, position manager, kill switch.

Steps 2 and 3 only happen if step 1 produces a positive expected PnL on a
multi-day recording.
