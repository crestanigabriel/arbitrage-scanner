from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest

from builders import PAIR, T0, opportunity, spread
from detector.domain.detection import Evaluation, InsufficientLiquidity, Stale
from detector.domain.tracker import Closed, Opened, Updated
from detector.persistence.rows import STORED_DIGITS, opportunity_row, spread_sample_row


def digits(value: Decimal) -> int:
    return len(value.as_tuple().digits)


def test_an_open_opportunity_has_no_close() -> None:
    opp = opportunity()

    for event in (Opened(opp), Updated(opp)):
        row = opportunity_row(event)
        assert row.key == (PAIR, T0)
        assert (row.closed_at, row.close_reason) == (None, None)
        assert row.last_seen_at == T0 + timedelta(milliseconds=250)
        assert row.observations == 3
        assert row.peak_at == T0 + timedelta(milliseconds=100)
        assert row.buy_last_trade_price == Decimal("100.1")
        assert row.sell_last_trade_price is None


def test_a_closed_opportunity_has_its_time_and_reason() -> None:
    closed = replace(opportunity(), closed_at=T0 + timedelta(seconds=1))

    row = opportunity_row(Closed(closed, "insufficient_liquidity"))

    assert row.closed_at == T0 + timedelta(seconds=1)
    assert row.close_reason == "insufficient_liquidity"


def test_decimals_are_rounded_to_the_stored_digits() -> None:
    peak = spread()
    assert digits(peak.buy.fill.vwap_price) > STORED_DIGITS  # the domain keeps up to 50

    row = opportunity_row(Opened(opportunity()))

    assert digits(row.buy_vwap_price) == STORED_DIGITS
    assert row.buy_vwap_price == pytest.approx(peak.buy.fill.vwap_price, rel=Decimal("1e-19"))
    assert row.notional == Decimal(1000)  # short values stay as they are
    assert row.peak_net_bps == pytest.approx(peak.net_bps, rel=Decimal("1e-19"))


def test_a_spread_sample_has_the_numbers() -> None:
    s = spread()
    at = T0 + timedelta(seconds=2)

    row = spread_sample_row(at, Evaluation(PAIR, s, Decimal(100), None))

    assert (row.time, row.symbol, row.buy_exchange, row.sell_exchange) == (
        at,
        "BTC-USD",
        "kraken",
        "coinbase",
    )
    assert row.outcome == "spread"
    assert row.net_bps == pytest.approx(s.net_bps, rel=Decimal("1e-19"))
    assert row.gross_bps == pytest.approx(s.gross_bps, rel=Decimal("1e-19"))
    assert row.quantity == pytest.approx(s.quantity, rel=Decimal("1e-19"))
    assert row.notional == Decimal(1000)
    assert row.sell_vwap_price == Decimal(101)


@pytest.mark.parametrize(
    ("outcome", "name"),
    [
        (Stale("kraken", timedelta(seconds=4)), "stale"),
        (
            InsufficientLiquidity("coinbase", "sell", Decimal(10), Decimal(2)),
            "insufficient_liquidity",
        ),
    ],
)
def test_a_sample_without_a_spread_has_only_its_outcome(
    outcome: Stale | InsufficientLiquidity, name: str
) -> None:
    row = spread_sample_row(T0, Evaluation(PAIR, outcome, None, None))

    assert row.outcome == name
    assert (row.gross_bps, row.net_bps, row.quantity, row.notional) == (None, None, None, None)
    assert (row.buy_vwap_price, row.sell_vwap_price) == (None, None)
