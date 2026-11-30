from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import structlog
from structlog.testing import capture_logs

from builders import T0, book, levels
from detector.adapters.log_sink import LoggingOpportunitySink
from detector.domain.detection import Pair, Spread, evaluate
from detector.domain.fees import FeeSchedule
from detector.domain.tracker import Closed, Opened, Opportunity, Updated

PAIR = Pair("BTC-USD", "kraken", "coinbase")


def spread() -> Spread:
    buy = book("kraken", asks=levels(("100", "3"), ("100.5", "10")))
    sell = book("coinbase", bids=levels(("101", "100")))
    fees = FeeSchedule({"kraken": Decimal(10), "coinbase": Decimal(10)})
    result = evaluate(buy, sell, Decimal(1000), fees)
    assert isinstance(result, Spread)
    return result


def opportunity() -> Opportunity:
    return Opportunity(
        pair=PAIR,
        opened_at=T0,
        last_seen_at=T0 + timedelta(milliseconds=250),
        observations=3,
        peak=spread(),
        peak_at=T0 + timedelta(milliseconds=100),
        buy_last_trade_price=Decimal("100.1"),
        sell_last_trade_price=None,
    )


def test_logs_each_lifecycle_event() -> None:
    sink = LoggingOpportunitySink(structlog.get_logger())
    opp = opportunity()
    closed = replace(opp, closed_at=T0 + timedelta(milliseconds=300))

    with capture_logs() as logs:
        sink.record(Opened(opp))
        sink.record(Updated(opp))
        sink.record(Closed(closed, "stale"))

    assert [log["event"] for log in logs] == [
        "opportunity_opened",
        "opportunity_updated",
        "opportunity_closed",
    ]
    opened, _, last = logs
    assert opened["symbol"] == "BTC-USD"
    assert (opened["buy_exchange"], opened["sell_exchange"]) == ("kraken", "coinbase")
    assert opened["closed_at"] is None
    assert opened["duration_ms"] == 250
    assert opened["observations"] == 3
    assert opened["buy_last_trade_price"] == "100.1"
    assert opened["sell_last_trade_price"] is None
    assert last["reason"] == "stale"
    assert last["closed_at"] == (T0 + timedelta(milliseconds=300)).isoformat()
    assert last["duration_ms"] == 300


def test_decimals_are_strings_rounded_for_reading() -> None:
    sink = LoggingOpportunitySink(structlog.get_logger())

    with capture_logs() as logs:
        sink.record(Opened(opportunity()))

    [log] = logs
    # 300 at 100, then 700 at 100.5: 1000 / (3 + 700/100.5) = 100.3494757863...
    assert log["buy_vwap_price"] == "100.349475786"
    assert log["notional"] == "1000"
    assert all(
        isinstance(log[k], str)
        for k in ("peak_net_bps", "peak_gross_bps", "quantity", "notional", "sell_vwap_price")
    )
    assert len(Decimal(log["peak_net_bps"]).as_tuple().digits) <= 12
