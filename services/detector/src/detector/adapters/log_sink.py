"""An `OpportunitySink` that logs each lifecycle event, until M6 stores them."""

from datetime import timedelta
from decimal import Context, Decimal
from typing import Any

from structlog.typing import FilteringBoundLogger

from detector.domain.tracker import Closed, Event, Opened, Opportunity, Updated

_MS = timedelta(milliseconds=1)
_READABLE = Context(prec=12)


class LoggingOpportunitySink:
    """Logs `opportunity_opened`, `opportunity_updated` and `opportunity_closed`.

    Decimals are logged as strings, never floats. Values the domain computed (VWAPs, spreads)
    carry up to 50 digits, so they are rounded to 12 significant digits for reading.
    """

    def __init__(self, log: FilteringBoundLogger) -> None:
        self._log = log

    def record(self, event: Event) -> None:
        match event:
            case Opened(opportunity=opp):
                self._log.info("opportunity_opened", **_fields(opp))
            case Updated(opportunity=opp):
                self._log.info("opportunity_updated", **_fields(opp))
            case Closed(opportunity=opp, reason=reason):
                self._log.info("opportunity_closed", reason=reason, **_fields(opp))


def _fields(opp: Opportunity) -> dict[str, Any]:
    peak = opp.peak
    return {
        "symbol": opp.pair.symbol,
        "buy_exchange": opp.pair.buy_exchange,
        "sell_exchange": opp.pair.sell_exchange,
        "opened_at": opp.opened_at.isoformat(),
        "closed_at": opp.closed_at.isoformat() if opp.closed_at else None,
        "duration_ms": opp.duration // _MS,
        "observations": opp.observations,
        "peak_at": opp.peak_at.isoformat(),
        "peak_net_bps": _text(peak.net_bps),
        "peak_gross_bps": _text(peak.gross_bps),
        "quantity": _text(peak.quantity),
        "notional": _text(peak.notional),
        "buy_vwap_price": _text(peak.buy.fill.vwap_price),
        "sell_vwap_price": _text(peak.sell.fill.vwap_price),
        "buy_last_trade_price": _text(opp.buy_last_trade_price),
        "sell_last_trade_price": _text(opp.sell_last_trade_price),
    }


def _text(value: Decimal | None) -> str | None:
    # Rounded and stripped of trailing zeros, written without an exponent ("1000", not "1E+3").
    return None if value is None else format(_READABLE.normalize(value), "f")
