"""Load recorded parquet snapshots into a tidy polars frame."""

from __future__ import annotations

from pathlib import Path

import polars as pl


def load_symbol(data_dir: Path, exchange: str, symbol: str) -> pl.DataFrame:
    """Load all parquet files recorded for one venue+symbol.

    Returns a frame sorted by ``ts_local_ms`` ascending. If no files exist,
    returns an empty frame.
    """
    safe_sym = symbol.replace("/", "_")
    folder = data_dir / exchange / safe_sym
    if not folder.exists():
        return pl.DataFrame()
    files = sorted(folder.glob("*.parquet"))
    if not files:
        return pl.DataFrame()
    df = pl.concat([pl.read_parquet(f) for f in files], how="vertical_relaxed")
    return df.sort("ts_local_ms")


def discover_universe(data_dir: Path) -> dict[str, set[str]]:
    """Return ``{exchange: {symbol, ...}}`` for all recorded data."""
    out: dict[str, set[str]] = {}
    if not data_dir.exists():
        return out
    for venue_dir in data_dir.iterdir():
        if not venue_dir.is_dir():
            continue
        symbols: set[str] = set()
        for sym_dir in venue_dir.iterdir():
            if not sym_dir.is_dir():
                continue
            if any(sym_dir.glob("*.parquet")):
                symbols.add(sym_dir.name.replace("_", "/", 1))
        if symbols:
            out[venue_dir.name] = symbols
    return out
