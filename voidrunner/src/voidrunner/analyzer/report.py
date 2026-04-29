"""Aggregate trade DataFrame into a human-readable markdown report."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import polars as pl


def summarise(trades: pl.DataFrame, data_window_hours: float) -> dict[str, object]:
    if trades.is_empty():
        return {
            "total_trades": 0,
            "data_window_hours": data_window_hours,
            "total_pnl_usdt": 0.0,
            "expected_pnl_per_day_usdt": 0.0,
        }
    total = len(trades)
    pnl = trades["pnl_usdt"].sum()
    win_rate = (trades["net_pnl_bps"] > 0).mean()
    median_hold = trades["hold_ms"].median()
    median_open = trades["open_spread_bps_quoted"].median()
    median_realised = trades["open_spread_bps_realised"].median()
    median_net = trades["net_pnl_bps"].median()
    by_pair = (
        trades.group_by("venue_pair")
        .agg(
            pl.len().alias("n"),
            pl.col("pnl_usdt").sum().alias("pnl_usdt"),
            pl.col("net_pnl_bps").mean().alias("avg_net_bps"),
            pl.col("hold_ms").median().alias("median_hold_ms"),
        )
        .sort("pnl_usdt", descending=True)
    )
    by_symbol = (
        trades.group_by("symbol")
        .agg(
            pl.len().alias("n"),
            pl.col("pnl_usdt").sum().alias("pnl_usdt"),
            pl.col("net_pnl_bps").mean().alias("avg_net_bps"),
        )
        .sort("pnl_usdt", descending=True)
        .head(20)
    )
    return {
        "total_trades": total,
        "data_window_hours": data_window_hours,
        "total_pnl_usdt": float(pnl),
        "expected_pnl_per_day_usdt": float(pnl) * (24.0 / max(data_window_hours, 1e-9)),
        "win_rate": float(win_rate),
        "median_hold_ms": float(median_hold),
        "median_open_spread_bps_quoted": float(median_open),
        "median_open_spread_bps_realised": float(median_realised),
        "median_net_bps": float(median_net),
        "by_pair": by_pair,
        "by_symbol": by_symbol,
    }


def render_markdown(summary: dict[str, object], params_repr: str) -> str:
    out: list[str] = []
    out.append("# VoidRunner backtest report\n")
    out.append(f"_Generated: {datetime.now(tz=UTC).isoformat()}_\n")
    out.append(f"\n**Params**: `{params_repr}`\n")
    out.append("\n## Summary\n")
    out.append(f"- Data window: **{summary['data_window_hours']:.2f} h**")
    out.append(f"- Total simulated trades: **{summary['total_trades']}**")
    if summary["total_trades"] == 0:
        out.append("\n_No trades qualified at the configured thresholds. Either the edge is below threshold or the data window is too short._\n")
        return "\n".join(out)
    out.append(f"- Total simulated PnL: **${summary['total_pnl_usdt']:.2f}**")
    out.append(f"- Extrapolated to 24h: **${summary['expected_pnl_per_day_usdt']:.2f}**")
    out.append(f"- Win rate (net > 0): **{summary['win_rate']*100:.1f}%**")
    out.append(f"- Median net PnL per trade: **{summary['median_net_bps']:.1f} bps**")
    out.append(f"- Median hold time: **{summary['median_hold_ms']:.0f} ms**")
    out.append(
        f"- Median quoted/realised open spread: **{summary['median_open_spread_bps_quoted']:.1f} / "
        f"{summary['median_open_spread_bps_realised']:.1f} bps**  _(gap = slippage + latency cost)_"
    )

    out.append("\n## PnL by venue pair\n")
    out.append(_df_to_md(summary["by_pair"]))  # type: ignore[arg-type]

    out.append("\n## Top 20 symbols by PnL\n")
    out.append(_df_to_md(summary["by_symbol"]))  # type: ignore[arg-type]

    out.append(
        "\n## Caveats\n"
        "- This is a *paper* simulation against your own recorded books. The "
        "real bot will face requote rejections, partial fills, MEXC API "
        "shadow-bans, and funding payments on perp legs not modelled here.\n"
        "- A 24h extrapolation from a short window is noisy. Run ≥24h of "
        "recording before trusting any per-day figure.\n"
        "- Fees use the conservative defaults in `voidrunner.core.fees`. If "
        "your account qualifies for the MEXC 0%-spot promo on more pairs, "
        "tighten them and re-run.\n"
    )
    return "\n".join(out)


def _df_to_md(df: pl.DataFrame) -> str:
    if df.is_empty():
        return "_(empty)_"
    cols = df.columns
    head = "| " + " | ".join(cols) + " |"
    sep = "| " + " | ".join("---" for _ in cols) + " |"
    rows = []
    for r in df.iter_rows():
        rows.append("| " + " | ".join(_fmt(v) for v in r) + " |")
    return "\n".join([head, sep, *rows])


def _fmt(v: object) -> str:
    if isinstance(v, float):
        return f"{v:.3f}"
    return str(v)


def write_report(out_path: Path, summary: dict[str, object], params_repr: str) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(render_markdown(summary, params_repr), encoding="utf-8")
