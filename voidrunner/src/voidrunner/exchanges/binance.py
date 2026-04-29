"""Binance spot + USDT-M perp partial-book-depth feeds (JSON, top-5 @ 100ms)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

import orjson
import structlog
import websockets

from voidrunner.core.symbols import to_binance
from voidrunner.core.types import ExchangeId, OrderBookLevel, OrderBookSnapshot
from voidrunner.exchanges.base import OrderBookFeed

log = structlog.get_logger()

_SPOT_WSS = "wss://stream.binance.com:9443/stream?streams="
_PERP_WSS = "wss://fstream.binance.com/stream?streams="


class _BinanceFeedBase(OrderBookFeed):
    exchange: ExchangeId
    base_url: str

    def __init__(self, symbols: list[str]) -> None:
        super().__init__(symbols)
        self._native_to_canonical = {to_binance(s): s for s in symbols}

    def _build_url(self) -> str:
        streams = "/".join(f"{n}@depth5@100ms" for n in self._native_to_canonical)
        return f"{self.base_url}{streams}"

    async def stream(self) -> AsyncIterator[OrderBookSnapshot]:  # type: ignore[override]
        backoff = 1.0
        while not self._stop.is_set():
            url = self._build_url()
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_size=2**20,
                ) as ws:
                    log.info("binance_ws.connected", exchange=self.exchange, url=url)
                    backoff = 1.0
                    async for raw in ws:
                        snap = self._parse(raw)
                        if snap is not None:
                            yield snap
            except Exception as e:
                log.warning(
                    "binance_ws.disconnected",
                    exchange=self.exchange,
                    err=str(e),
                    backoff=backoff,
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    def _parse(self, raw: str | bytes) -> OrderBookSnapshot | None:
        try:
            msg = orjson.loads(raw)
        except orjson.JSONDecodeError:
            return None
        # Combined-stream wrapper: {"stream": "...", "data": {...}}
        data = msg.get("data") if "data" in msg else msg
        stream = msg.get("stream", "")
        if not isinstance(data, dict):
            return None
        # Partial book depth payload: {"lastUpdateId": .., "bids": [...], "asks": [...]}
        # Perp stream wraps with {"e","E","T","s","U","u","pu","b","a"}.
        bids_raw = data.get("bids") or data.get("b")
        asks_raw = data.get("asks") or data.get("a")
        if not bids_raw or not asks_raw:
            return None
        # Resolve symbol from the stream name (more reliable than payload field).
        native = stream.split("@", 1)[0] if stream else (data.get("s", "")).lower()
        canonical = self._native_to_canonical.get(native)
        if canonical is None:
            return None
        bids = [OrderBookLevel(float(p), float(q)) for p, q in bids_raw[:5]]
        asks = [OrderBookLevel(float(p), float(q)) for p, q in asks_raw[:5]]
        ts_exch = data.get("E") or data.get("T")
        return OrderBookSnapshot(
            exchange=self.exchange,
            symbol=canonical,
            ts_local_ms=int(time.time() * 1000),
            ts_exchange_ms=int(ts_exch) if ts_exch is not None else None,
            bids=bids,
            asks=asks,
        )


class BinanceSpotFeed(_BinanceFeedBase):
    exchange = ExchangeId.BINANCE_SPOT
    base_url = _SPOT_WSS
    name = "binance_spot"


class BinancePerpFeed(_BinanceFeedBase):
    exchange = ExchangeId.BINANCE_PERP
    base_url = _PERP_WSS
    name = "binance_perp"
