import pytest

from voidrunner.core.symbols import normalise, to_binance, to_mexc


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("BTCUSDT", "BTC/USDT"),
        ("btcusdt", "BTC/USDT"),
        ("BTC_USDT", "BTC/USDT"),
        ("BTC-USDT", "BTC/USDT"),
        ("PEPEUSDC", "PEPE/USDC"),
        ("ETHBTC", "ETH/BTC"),
    ],
)
def test_normalise(raw: str, expected: str) -> None:
    assert normalise(raw) == expected


def test_normalise_unknown_quote_raises() -> None:
    with pytest.raises(ValueError):
        normalise("BTCXYZ")


def test_to_binance() -> None:
    assert to_binance("BTC/USDT") == "btcusdt"


def test_to_mexc() -> None:
    assert to_mexc("BTC/USDT") == "BTCUSDT"
