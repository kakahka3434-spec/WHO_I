"""VoidRunner CLI: sniff, analyze, report."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import asdict
from pathlib import Path
from typing import Annotated

import polars as pl
import structlog
import typer
from rich.console import Console

from voidrunner.analyzer.backtest import (
    DEFAULT_VENUE_PAIRS,
    BacktestParams,
    run_symbol,
)
from voidrunner.analyzer.loader import discover_universe
from voidrunner.analyzer.report import render_markdown, summarise, write_report
from voidrunner.core.symbols import DEFAULT_UNIVERSE
from voidrunner.sniffer.runner import run_sniffer

app = typer.Typer(no_args_is_help=True, add_completion=False)
console = Console()


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        format="%(message)s",
        level=logging.DEBUG if verbose else logging.INFO,
    )
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.dev.ConsoleRenderer(),
        ]
    )


@app.command()
def sniff(
    data_dir: Annotated[Path, typer.Option("--data-dir", "-d", help="Where to write parquet files")] = Path("data/raw"),
    duration: Annotated[float | None, typer.Option("--duration", "-t", help="Auto-stop after N seconds")] = None,
    venues: Annotated[str, typer.Option("--venues", help="Comma-separated subset of binance_spot,binance_perp,mexc_spot,mexc_perp")] = "binance_spot,binance_perp,mexc_spot,mexc_perp",
    symbols: Annotated[str | None, typer.Option("--symbols", help="Comma-separated canonical symbols, e.g. BTC/USDT,ETH/USDT")] = None,
    opportunities_csv: Annotated[Path | None, typer.Option("--opportunities-csv", help="Also append every cross-venue arb window above threshold to this CSV (live, no simulation).")] = None,
    opp_threshold_bps: Annotated[float, typer.Option("--opp-threshold-bps", help="Min top-of-book spread (bps) to log a window")] = 20.0,
    opp_notional: Annotated[float, typer.Option("--opp-notional", help="Notional USDT used to compute executable spread / depth")] = 150.0,
    verbose: Annotated[bool, typer.Option("--verbose", "-v")] = False,
) -> None:
    """Stream order books from configured venues and write to parquet.

    Pass ``--opportunities-csv path.csv`` to also log live cross-venue spread
    windows in real time. This is the "scouting" mode: see what opportunities
    actually appear before deciding to trade them.
    """
    _setup_logging(verbose)
    venue_set = {v.strip() for v in venues.split(",") if v.strip()}
    sym_list = [s.strip() for s in symbols.split(",")] if symbols else list(DEFAULT_UNIVERSE)
    asyncio.run(
        run_sniffer(
            out_dir=data_dir,
            symbols=sym_list,
            venues=venue_set,
            duration_s=duration,
            opportunities_csv=opportunities_csv,
            opp_threshold_bps=opp_threshold_bps,
            opp_notional_usdt=opp_notional,
        )
    )


@app.command()
def universe(
    data_dir: Annotated[Path, typer.Option("--data-dir", "-d")] = Path("data/raw"),
) -> None:
    """List recorded venues / symbols."""
    found = discover_universe(data_dir)
    if not found:
        console.print(f"[yellow]No data under {data_dir}[/]")
        raise typer.Exit(code=1)
    for venue, syms in sorted(found.items()):
        console.print(f"[bold]{venue}[/]: {len(syms)} symbols")
        for s in sorted(syms):
            console.print(f"  - {s}")


@app.command()
def analyze(
    data_dir: Annotated[Path, typer.Option("--data-dir", "-d")] = Path("data/raw"),
    out: Annotated[Path, typer.Option("--out", "-o")] = Path("reports/backtest.md"),
    trades_csv: Annotated[Path | None, typer.Option("--trades-csv")] = None,
    notional: Annotated[float, typer.Option("--notional")] = 150.0,
    open_bps: Annotated[float, typer.Option("--open-bps")] = 30.0,
    close_bps: Annotated[float, typer.Option("--close-bps")] = 5.0,
    latency_ms: Annotated[int, typer.Option("--latency-ms")] = 100,
    max_hold_ms: Annotated[int, typer.Option("--max-hold-ms")] = 30_000,
    verbose: Annotated[bool, typer.Option("--verbose", "-v")] = False,
) -> None:
    """Run the hedged-spread backtest over recorded data and write a report."""
    _setup_logging(verbose)
    params = BacktestParams(
        notional_usdt=notional,
        open_spread_bps=open_bps,
        close_spread_bps=close_bps,
        latency_ms=latency_ms,
        max_hold_ms=max_hold_ms,
    )
    found = discover_universe(data_dir)
    if not found:
        console.print(f"[red]No recorded data in {data_dir}[/]")
        raise typer.Exit(code=1)

    common_symbols: set[str] = set.intersection(*(set(s) for s in found.values()))
    if not common_symbols:
        console.print("[yellow]No symbol present on >=2 venues; nothing to compare.[/]")
        raise typer.Exit(code=1)

    all_trades: list[pl.DataFrame] = []
    for sym in sorted(common_symbols):
        df = run_symbol(data_dir, sym, DEFAULT_VENUE_PAIRS, params)
        if not df.is_empty():
            all_trades.append(df)
    trades = pl.concat(all_trades, how="vertical_relaxed") if all_trades else pl.DataFrame()

    # Estimate window length from one venue's recorded span.
    window_h = _estimate_window_hours(data_dir, found)
    summary = summarise(trades, data_window_hours=window_h)
    write_report(out, summary, params_repr=str(asdict(params)))
    console.print(render_markdown(summary, params_repr=str(asdict(params))))
    console.print(f"\n[green]Report written to[/] {out}")
    if trades_csv is not None and not trades.is_empty():
        trades_csv.parent.mkdir(parents=True, exist_ok=True)
        trades.write_csv(trades_csv)
        console.print(f"[green]Trades written to[/] {trades_csv}")


def _estimate_window_hours(data_dir: Path, found: dict[str, set[str]]) -> float:
    from voidrunner.analyzer.loader import load_symbol

    spans: list[float] = []
    for venue, syms in found.items():
        for sym in syms:
            df = load_symbol(data_dir, venue, sym)
            if df.is_empty():
                continue
            ts_min = df["ts_local_ms"].min()
            ts_max = df["ts_local_ms"].max()
            if ts_min is not None and ts_max is not None:
                spans.append((float(ts_max) - float(ts_min)) / 3_600_000.0)
            break
        if spans:
            break
    return max(spans) if spans else 0.0


if __name__ == "__main__":
    app()
