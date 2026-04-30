"""Top-level sniffer that fans out N exchange feeds into one recorder."""

from __future__ import annotations

import asyncio
import contextlib
import signal
import time
from pathlib import Path

import structlog

from voidrunner.core.symbols import DEFAULT_UNIVERSE
from voidrunner.exchanges.base import OrderBookFeed
from voidrunner.exchanges.binance import BinancePerpFeed, BinanceSpotFeed
from voidrunner.exchanges.mexc import MexcPerpFeed, MexcSpotFeed
from voidrunner.sniffer.opportunities import OpportunityConfig, OpportunityLogger
from voidrunner.sniffer.recorder import ParquetRecorder

log = structlog.get_logger()


def _build_feeds(symbols: list[str], venues: set[str]) -> list[OrderBookFeed]:
    feeds: list[OrderBookFeed] = []
    if "binance_spot" in venues:
        feeds.append(BinanceSpotFeed(symbols))
    if "binance_perp" in venues:
        feeds.append(BinancePerpFeed(symbols))
    if "mexc_spot" in venues:
        feeds.append(MexcSpotFeed(symbols))
    if "mexc_perp" in venues:
        feeds.append(MexcPerpFeed(symbols))
    return feeds


async def _drive_feed(
    feed: OrderBookFeed,
    recorder: ParquetRecorder,
    counters: dict[str, int],
    opp_logger: OpportunityLogger | None,
) -> None:
    async for snap in feed.stream():
        await recorder.push(snap)
        if opp_logger is not None:
            await opp_logger.push(snap)
        counters[feed.name] = counters.get(feed.name, 0) + 1


async def run_sniffer(
    out_dir: Path,
    symbols: list[str] | None = None,
    venues: set[str] | None = None,
    duration_s: float | None = None,
    opportunities_csv: Path | None = None,
    opp_threshold_bps: float = 20.0,
    opp_notional_usdt: float = 150.0,
) -> None:
    symbols = symbols or list(DEFAULT_UNIVERSE)
    venues = venues or {"binance_spot", "binance_perp", "mexc_spot", "mexc_perp"}
    feeds = _build_feeds(symbols, venues)
    if not feeds:
        raise ValueError("no feeds enabled")
    out_dir.mkdir(parents=True, exist_ok=True)
    recorder = ParquetRecorder(out_dir)
    counters: dict[str, int] = {}

    opp_logger: OpportunityLogger | None = None
    if opportunities_csv is not None:
        opp_logger = OpportunityLogger(
            OpportunityConfig(
                csv_path=opportunities_csv,
                threshold_bps=opp_threshold_bps,
                notional_usdt=opp_notional_usdt,
            )
        )
        opp_logger.open()

    log.info(
        "sniffer.starting",
        out_dir=str(out_dir),
        symbols=len(symbols),
        feeds=[f.name for f in feeds],
        duration_s=duration_s,
    )

    feed_tasks = [
        asyncio.create_task(_drive_feed(f, recorder, counters, opp_logger), name=f.name)
        for f in feeds
    ]
    stop_event = asyncio.Event()

    def _request_stop(*_: object) -> None:
        log.info("sniffer.stop_requested")
        stop_event.set()
        for f in feeds:
            f.stop()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _request_stop)

    async def _stats_loop() -> None:
        start = time.time()
        while not stop_event.is_set():
            await asyncio.sleep(10)
            elapsed = time.time() - start
            log.info(
                "sniffer.stats",
                elapsed_s=int(elapsed),
                msgs=dict(counters),
                rows_written=recorder.total_rows,
                opportunities_logged=opp_logger.stats["logged"] if opp_logger else 0,
            )

    stats_task = asyncio.create_task(_stats_loop(), name="stats")

    try:
        if duration_s is not None:
            await asyncio.wait_for(stop_event.wait(), timeout=duration_s)
    except TimeoutError:
        pass
    finally:
        _request_stop()
        for t in feed_tasks:
            t.cancel()
        await asyncio.gather(*feed_tasks, return_exceptions=True)
        stats_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await stats_task
        await recorder.flush_all()
        if opp_logger is not None:
            opp_logger.close()
        log.info(
            "sniffer.stopped",
            total_rows=recorder.total_rows,
            msgs=dict(counters),
            opportunities_logged=opp_logger.stats["logged"] if opp_logger else 0,
        )
