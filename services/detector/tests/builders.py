"""Concise builders for domain values and database rows in tests."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from detector.domain.detection import Pair, Spread, evaluate
from detector.domain.fees import FeeSchedule
from detector.domain.model import Book, Level, Side, Trade
from detector.domain.tracker import CloseReason, Opportunity
from detector.persistence.rows import OpportunityRow, ProcessingStatsRow, SpreadSampleRow

T0 = datetime(2026, 11, 24, 12, 0, 0, tzinfo=UTC)


def levels(*pairs: tuple[str, str]) -> tuple[Level, ...]:
    """Levels from (price, quantity) strings, in the order given."""
    return tuple(Level(Decimal(p), Decimal(q)) for p, q in pairs)


def book(
    exchange: str = "kraken",
    symbol: str = "BTC-USD",
    *,
    bids: tuple[Level, ...] = (),
    asks: tuple[Level, ...] = (),
    published_ts: datetime = T0,
    sequence: int = 1,
) -> Book:
    return Book(
        exchange=exchange,
        symbol=symbol,
        sequence=sequence,
        bids=bids,
        asks=asks,
        exchange_ts=published_ts,
        received_ts=published_ts,
        published_ts=published_ts,
    )


def trade(
    exchange: str,
    price: str,
    published_ts: datetime,
    *,
    symbol: str = "BTC-USD",
    trade_id: str = "1",
    taker_side: Side = "buy",
) -> Trade:
    return Trade(
        exchange=exchange,
        symbol=symbol,
        trade_id=trade_id,
        price=Decimal(price),
        quantity=Decimal("0.01"),
        taker_side=taker_side,
        exchange_ts=published_ts,
        received_ts=published_ts,
        published_ts=published_ts,
    )


PAIR = Pair("BTC-USD", "kraken", "coinbase")


def spread() -> Spread:
    """Kraken to Coinbase at 1000 USD and 10 bps each. Two ask levels give a VWAP with a long
    expansion: 1000 / (3 + 700/100.5)."""
    buy = book("kraken", asks=levels(("100", "3"), ("100.5", "10")))
    sell = book("coinbase", bids=levels(("101", "100")))
    fees = FeeSchedule({"kraken": Decimal(10), "coinbase": Decimal(10)})
    result = evaluate(buy, sell, Decimal(1000), fees)
    assert isinstance(result, Spread)
    return result


def opportunity() -> Opportunity:
    """An open opportunity of `PAIR` at `spread()`, opened at T0."""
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


def opportunity_row(
    opened_at: datetime = T0,
    *,
    observations: int = 1,
    close_reason: CloseReason | None = None,
    buy_exchange: str = "kraken",
    sell_exchange: str = "coinbase",
    peak_net_bps: str = "1.5",
) -> OpportunityRow:
    """An opportunity row, closed one second after it opened when `close_reason` is given."""
    return OpportunityRow(
        symbol="BTC-USD",
        buy_exchange=buy_exchange,
        sell_exchange=sell_exchange,
        opened_at=opened_at,
        last_seen_at=opened_at + timedelta(milliseconds=observations),
        closed_at=None if close_reason is None else opened_at + timedelta(seconds=1),
        close_reason=close_reason,
        observations=observations,
        peak_at=opened_at,
        peak_net_bps=Decimal(peak_net_bps),
        peak_gross_bps=Decimal("101.5"),
        quantity=Decimal("0.170182007799"),
        notional=Decimal(10000),
        buy_vwap_price=Decimal("58759.4"),
        sell_vwap_price=Decimal("58768.21"),
        buy_last_trade_price=Decimal("58759.4"),
        sell_last_trade_price=None,
    )


def sample_row(time: datetime = T0, net_bps: str | None = "-1.25") -> SpreadSampleRow:
    """A spread sample: a "spread" with `net_bps`, or "stale" without one."""
    if net_bps is None:
        return SpreadSampleRow(
            time, "BTC-USD", "kraken", "coinbase", "stale", None, None, None, None, None, None
        )
    return SpreadSampleRow(
        time=time,
        symbol="BTC-USD",
        buy_exchange="kraken",
        sell_exchange="coinbase",
        outcome="spread",
        gross_bps=Decimal(net_bps) + 100,
        net_bps=Decimal(net_bps),
        quantity=Decimal("0.17"),
        notional=Decimal(10000),
        buy_vwap_price=Decimal("58759.4"),
        sell_vwap_price=Decimal("58752.06"),
    )


def stats_row(bucket_start: datetime = T0, books: int = 10) -> ProcessingStatsRow:
    return ProcessingStatsRow(bucket_start, 10, "kraken", "BTC-USD", books, 3, 0)
