"""Abstract WebSocket order-book feed."""

from __future__ import annotations

import abc
import asyncio
from collections.abc import AsyncIterator

from voidrunner.core.types import OrderBookSnapshot


class OrderBookFeed(abc.ABC):
    """Async iterator of ``OrderBookSnapshot`` events for a fixed symbol set.

    Implementations must:
    * reconnect on disconnect with exponential back-off,
    * keep yielding even when individual symbols have no traffic,
    * never silently drop snapshots — a sniffer that loses data is useless.
    """

    name: str

    def __init__(self, symbols: list[str]) -> None:
        self.symbols = list(symbols)
        self._stop = asyncio.Event()

    @abc.abstractmethod
    def stream(self) -> AsyncIterator[OrderBookSnapshot]: ...

    def stop(self) -> None:
        self._stop.set()
