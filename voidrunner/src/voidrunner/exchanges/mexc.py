"""MEXC spot (protobuf) and perp (JSON) partial-depth feeds.

Spot uses the v3 protobuf push API at ``wss://wbs-api.mexc.com/ws``. The
``spot@public.limit.depth.v3.api.pb@<SYM>@5`` channel returns top-5 bids/asks
each time the book changes, which is what we need for arbitrage research.

Perp uses ``wss://contract.mexc.com/edge`` with the JSON ``sub.depth`` channel.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

import orjson
import structlog
import websockets

from voidrunner.core.symbols import to_mexc
from voidrunner.core.types import ExchangeId, OrderBookLevel, OrderBookSnapshot
from voidrunner.exchanges.base import OrderBookFeed
from voidrunner.exchanges.mexc_proto import PushDataV3ApiWrapper_pb2 as _wrapper_pb

log = structlog.get_logger()

_SPOT_WSS = "wss://wbs-api.mexc.com/ws"
_PERP_WSS = "wss://contract.mexc.com/edge"


class MexcSpotFeed(OrderBookFeed):
    exchange = ExchangeId.MEXC_SPOT
    name = "mexc_spot"

    def __init__(self, symbols: list[str], depth: int = 5) -> None:
        super().__init__(symbols)
        self._depth = depth
        self._native_to_canonical = {to_mexc(s): s for s in symbols}

    def _sub_messages(self) -> list[dict[str, object]]:
        # Each WS connection caps at 30 subs. We chunk if needed.
        params = [
            f"spot@public.limit.depth.v3.api.pb@{n}@{self._depth}"
            for n in self._native_to_canonical
        ]
        chunks = [params[i : i + 25] for i in range(0, len(params), 25)]
        return [{"method": "SUBSCRIPTION", "params": chunk} for chunk in chunks]

    async def stream(self) -> AsyncIterator[OrderBookSnapshot]:  # type: ignore[override]
        backoff = 1.0
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                    _SPOT_WSS,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_size=2**20,
                ) as ws:
                    for sub in self._sub_messages():
                        await ws.send(orjson.dumps(sub).decode())
                    log.info("mexc_spot_ws.connected")
                    backoff = 1.0
                    keepalive_task = asyncio.create_task(self._keepalive(ws))
                    try:
                        async for raw in ws:
                            snap = self._parse(raw)
                            if snap is not None:
                                yield snap
                    finally:
                        keepalive_task.cancel()
            except Exception as e:
                log.warning("mexc_spot_ws.disconnected", err=str(e), backoff=backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    @staticmethod
    async def _keepalive(ws: websockets.ClientConnection) -> None:
        try:
            while True:
                await asyncio.sleep(15)
                await ws.send('{"method":"PING"}')
        except (asyncio.CancelledError, websockets.ConnectionClosed):
            return

    def _parse(self, raw: str | bytes) -> OrderBookSnapshot | None:
        # MEXC sends both binary protobuf push frames and JSON control frames
        # (sub acks, pongs). Binary frames arrive as ``bytes``; JSON as ``str``.
        if isinstance(raw, str):
            return None  # control frame
        try:
            wrapper = _wrapper_pb.PushDataV3ApiWrapper()
            wrapper.ParseFromString(raw)
        except Exception:
            return None
        if wrapper.WhichOneof("body") != "publicLimitDepths":
            return None
        depths = wrapper.publicLimitDepths
        canonical = self._native_to_canonical.get(wrapper.symbol)
        if canonical is None:
            return None
        bids = [OrderBookLevel(float(b.price), float(b.quantity)) for b in depths.bids[:5]]
        asks = [OrderBookLevel(float(a.price), float(a.quantity)) for a in depths.asks[:5]]
        if not bids or not asks:
            return None
        return OrderBookSnapshot(
            exchange=self.exchange,
            symbol=canonical,
            ts_local_ms=int(time.time() * 1000),
            ts_exchange_ms=int(wrapper.sendTime) if wrapper.HasField("sendTime") else None,
            bids=bids,
            asks=asks,
        )


class MexcPerpFeed(OrderBookFeed):
    exchange = ExchangeId.MEXC_PERP
    name = "mexc_perp"

    def __init__(self, symbols: list[str]) -> None:
        super().__init__(symbols)
        # MEXC perp uses BTC_USDT format (underscored).
        self._native_to_canonical = {f"{s.replace('/', '_')}": s for s in symbols}

    async def stream(self) -> AsyncIterator[OrderBookSnapshot]:  # type: ignore[override]
        backoff = 1.0
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                    _PERP_WSS,
                    ping_interval=None,  # MEXC perp wants application-level ping
                    ping_timeout=None,
                    close_timeout=5,
                    max_size=2**20,
                ) as ws:
                    for native in self._native_to_canonical:
                        await ws.send(
                            orjson.dumps(
                                {"method": "sub.depth", "param": {"symbol": native, "limit": 5}}
                            ).decode()
                        )
                    log.info("mexc_perp_ws.connected")
                    backoff = 1.0
                    keepalive_task = asyncio.create_task(self._keepalive(ws))
                    try:
                        async for raw in ws:
                            snap = self._parse(raw)
                            if snap is not None:
                                yield snap
                    finally:
                        keepalive_task.cancel()
            except Exception as e:
                log.warning("mexc_perp_ws.disconnected", err=str(e), backoff=backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    @staticmethod
    async def _keepalive(ws: websockets.ClientConnection) -> None:
        try:
            while True:
                await asyncio.sleep(15)
                await ws.send('{"method":"ping"}')
        except (asyncio.CancelledError, websockets.ConnectionClosed):
            return

    def _parse(self, raw: str | bytes) -> OrderBookSnapshot | None:
        try:
            msg = orjson.loads(raw)
        except orjson.JSONDecodeError:
            return None
        if msg.get("channel") != "push.depth":
            return None
        symbol_native = msg.get("symbol")
        canonical = self._native_to_canonical.get(symbol_native)
        if canonical is None:
            return None
        data = msg.get("data") or {}
        bids_raw = data.get("bids") or []
        asks_raw = data.get("asks") or []
        # MEXC perp returns [price, vol, ordersCount].
        bids = [OrderBookLevel(float(b[0]), float(b[1])) for b in bids_raw[:5]]
        asks = [OrderBookLevel(float(a[0]), float(a[1])) for a in asks_raw[:5]]
        if not bids or not asks:
            return None
        return OrderBookSnapshot(
            exchange=self.exchange,
            symbol=canonical,
            ts_local_ms=int(time.time() * 1000),
            ts_exchange_ms=int(msg.get("ts")) if msg.get("ts") is not None else None,
            bids=bids,
            asks=asks,
        )
