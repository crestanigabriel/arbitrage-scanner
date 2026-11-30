"""The rows the detector stores, mapped from the domain.

Each row type matches one table of `deploy/migrations`, field for field and in column order.
Decimals stay exact, but the domain computes VWAPs and spreads with up to 50 significant digits,
so they are rounded to `STORED_DIGITS` first. That is far below the precision of any price or
quantity an exchange quotes.
"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Context, Decimal
from typing import Literal

from detector.domain.detection import Evaluation, InsufficientLiquidity, Pair, Spread, Stale
from detector.domain.tracker import Closed, CloseReason, Event, Opportunity

STORED_DIGITS = 20
_STORED = Context(prec=STORED_DIGITS)

type Table = Literal["opportunities", "spread_samples", "processing_stats"]
TABLES: tuple[Table, ...] = ("opportunities", "spread_samples", "processing_stats")

# Why a spread sample has no spread, or "spread" when it has one.
type SampleOutcome = Literal["spread", "stale", "insufficient_liquidity"]


@dataclass(frozen=True, slots=True)
class OpportunityRow:
    """The latest state of one opportunity. Its key is the pair and `opened_at`."""

    symbol: str
    buy_exchange: str
    sell_exchange: str
    opened_at: datetime
    last_seen_at: datetime
    closed_at: datetime | None
    close_reason: CloseReason | None
    observations: int
    peak_at: datetime
    peak_net_bps: Decimal
    peak_gross_bps: Decimal
    quantity: Decimal
    notional: Decimal
    buy_vwap_price: Decimal
    sell_vwap_price: Decimal
    buy_last_trade_price: Decimal | None
    sell_last_trade_price: Decimal | None

    @property
    def key(self) -> tuple[Pair, datetime]:
        return Pair(self.symbol, self.buy_exchange, self.sell_exchange), self.opened_at


@dataclass(frozen=True, slots=True)
class SpreadSampleRow:
    """One pair's evaluation at `time`. Only a "spread" outcome has the numbers."""

    time: datetime
    symbol: str
    buy_exchange: str
    sell_exchange: str
    outcome: SampleOutcome
    gross_bps: Decimal | None
    net_bps: Decimal | None
    quantity: Decimal | None
    notional: Decimal | None
    buy_vwap_price: Decimal | None
    sell_vwap_price: Decimal | None


@dataclass(frozen=True, slots=True)
class ProcessingStatsRow:
    """What the detector processed for one exchange and symbol, in one window."""

    bucket_start: datetime
    interval_seconds: int
    exchange: str
    symbol: str
    books_received: int
    trades_received: int
    books_out_of_order: int


def opportunity_row(event: Event) -> OpportunityRow:
    """The opportunity's state after `event`. Only a `Closed` event sets the close reason."""
    if isinstance(event, Closed):
        return _opportunity_row(event.opportunity, event.reason)
    return open_opportunity_row(event.opportunity)


def open_opportunity_row(opp: Opportunity) -> OpportunityRow:
    """The current state of an opportunity still open.

    The tracker reports a new peak, not every observation, so a stored open opportunity's
    `last_seen_at` and `observations` lag until its next event. Writing this row catches up.
    """
    return _opportunity_row(opp, None)


def _opportunity_row(opp: Opportunity, close_reason: CloseReason | None) -> OpportunityRow:
    peak = opp.peak
    return OpportunityRow(
        symbol=opp.pair.symbol,
        buy_exchange=opp.pair.buy_exchange,
        sell_exchange=opp.pair.sell_exchange,
        opened_at=opp.opened_at,
        last_seen_at=opp.last_seen_at,
        closed_at=opp.closed_at,
        close_reason=close_reason,
        observations=opp.observations,
        peak_at=opp.peak_at,
        peak_net_bps=_stored(peak.net_bps),
        peak_gross_bps=_stored(peak.gross_bps),
        quantity=_stored(peak.quantity),
        notional=_stored(peak.notional),
        buy_vwap_price=_stored(peak.buy.fill.vwap_price),
        sell_vwap_price=_stored(peak.sell.fill.vwap_price),
        buy_last_trade_price=_maybe(opp.buy_last_trade_price),
        sell_last_trade_price=_maybe(opp.sell_last_trade_price),
    )


def spread_sample_row(at: datetime, evaluation: Evaluation) -> SpreadSampleRow:
    pair = evaluation.pair
    match evaluation.outcome:
        case Spread() as s:
            return SpreadSampleRow(
                time=at,
                symbol=pair.symbol,
                buy_exchange=pair.buy_exchange,
                sell_exchange=pair.sell_exchange,
                outcome="spread",
                gross_bps=_stored(s.gross_bps),
                net_bps=_stored(s.net_bps),
                quantity=_stored(s.quantity),
                notional=_stored(s.notional),
                buy_vwap_price=_stored(s.buy.fill.vwap_price),
                sell_vwap_price=_stored(s.sell.fill.vwap_price),
            )
        case Stale():
            return _without_spread(at, pair, "stale")
        case InsufficientLiquidity():
            return _without_spread(at, pair, "insufficient_liquidity")


def _without_spread(at: datetime, pair: Pair, outcome: SampleOutcome) -> SpreadSampleRow:
    return SpreadSampleRow(
        time=at,
        symbol=pair.symbol,
        buy_exchange=pair.buy_exchange,
        sell_exchange=pair.sell_exchange,
        outcome=outcome,
        gross_bps=None,
        net_bps=None,
        quantity=None,
        notional=None,
        buy_vwap_price=None,
        sell_vwap_price=None,
    )


def _stored(value: Decimal) -> Decimal:
    return _STORED.plus(value)


def _maybe(value: Decimal | None) -> Decimal | None:
    return None if value is None else _stored(value)
