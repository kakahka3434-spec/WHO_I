from voidrunner.analyzer.backtest import _walk_book


def test_walk_book_single_level_sufficient() -> None:
    # 1 BTC at $50000, level holds $50000 of liquidity, we need $150 → fills at 50000.
    avg = _walk_book([50_000.0], [1.0], target_quote=150.0)
    assert avg == 50_000.0


def test_walk_book_walks_multiple_levels() -> None:
    # First level only has $50, second level has $200 at higher price.
    avg = _walk_book(
        prices=[100.0, 101.0],
        qtys=[0.5, 2.0],  # level1 = $50, level2 = $202
        target_quote=150.0,
    )
    assert avg is not None
    # Bought $50 at 100, $100 at 101 → avg = (50 + 100) / (0.5 + 100/101) ≈ 100.66
    assert 100.5 < avg < 100.8


def test_walk_book_returns_none_when_book_too_thin() -> None:
    avg = _walk_book(prices=[100.0], qtys=[0.1], target_quote=150.0)  # only $10 visible
    assert avg is None


def test_walk_book_skips_invalid_levels() -> None:
    avg = _walk_book(prices=[None, 100.0], qtys=[None, 5.0], target_quote=150.0)  # type: ignore[list-item]
    assert avg == 100.0
