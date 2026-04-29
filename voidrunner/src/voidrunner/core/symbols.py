"""Symbol normalisation between exchanges.

Internal canonical form is ``BASE/QUOTE`` (e.g. ``BTC/USDT``). Each exchange
adapter converts between this and its own native string.
"""

from __future__ import annotations

# Quotes ordered from longest to shortest so we never split "USDT" as "US"+"DT".
_KNOWN_QUOTES = ("USDT", "USDC", "BUSD", "FDUSD", "TUSD", "BTC", "ETH", "BNB")


def normalise(raw: str) -> str:
    """Convert exchange-native symbol to ``BASE/QUOTE``.

    Accepts forms like ``BTCUSDT``, ``BTC_USDT``, ``btc-usdt``.
    """
    s = raw.upper().replace("-", "").replace("_", "").replace("/", "")
    for q in _KNOWN_QUOTES:
        if s.endswith(q) and len(s) > len(q):
            base = s[: -len(q)]
            return f"{base}/{q}"
    raise ValueError(f"cannot normalise symbol: {raw!r}")


def to_binance(canonical: str) -> str:
    base, quote = canonical.split("/")
    return f"{base}{quote}".lower()


def to_mexc(canonical: str) -> str:
    base, quote = canonical.split("/")
    return f"{base}{quote}".upper()


# Default research universe: liquid altcoins listed on both Binance and MEXC.
# Picked to favour pairs where MEXC tends to lag Binance on momentum bursts.
DEFAULT_UNIVERSE: tuple[str, ...] = (
    "BTC/USDT",
    "ETH/USDT",
    "SOL/USDT",
    "XRP/USDT",
    "DOGE/USDT",
    "ADA/USDT",
    "AVAX/USDT",
    "LINK/USDT",
    "DOT/USDT",
    "TRX/USDT",
    "MATIC/USDT",
    "LTC/USDT",
    "BCH/USDT",
    "NEAR/USDT",
    "APT/USDT",
    "SUI/USDT",
    "ARB/USDT",
    "OP/USDT",
    "INJ/USDT",
    "TIA/USDT",
    "SEI/USDT",
    "PEPE/USDT",
    "WIF/USDT",
    "BONK/USDT",
    "FLOKI/USDT",
    "ORDI/USDT",
    "JUP/USDT",
    "PYTH/USDT",
    "RNDR/USDT",
    "FET/USDT",
)
