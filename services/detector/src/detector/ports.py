"""Abstractions of the outside world that the detector depends on.

Concrete implementations live in `detector.adapters` and are wired in `detector.main`, the
composition root. Tests use fakes.

This module only declares types. It imports no IO library, and the domain imports it (for
`Clock`), so the domain types it refers to that import this module back are only imported for
type checking.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Literal, Protocol

from detector.domain.model import Book, Trade

if TYPE_CHECKING:
    from detector.domain.detection import Pair, Scan
    from detector.domain.tracker import Event
    from detector.persistence.rows import OpportunityRow, ProcessingStatsRow, SpreadSampleRow

type MarketEvent = Book | Trade
type MessageKind = Literal["book", "trade"]
# Why a message was not used: it could not be decoded, or its exchange has no configured fee.
type DropReason = Literal["invalid", "unknown_exchange"]


class Clock(Protocol):
    """A source of the current time."""

    def now(self) -> datetime:
        """Return the current time, timezone-aware."""
        ...


class MarketFeed(Protocol):
    """The books and trades the ingestor publishes, as domain values."""

    def events(self) -> AsyncIterator[MarketEvent]:
        """Yield books and trades as they arrive, until cancelled.

        Each book is the complete top of its book. A feed that starts yields the latest book of
        every (exchange, symbol) first, so the detector doesn't wait for the next publish.
        """
        ...


class OpportunitySink(Protocol):
    """Where opportunity lifecycle events go: the logs in M5, the database from M6.

    It is called on the detection path, so an implementation that does IO must queue and return.
    """

    def record(self, event: Event) -> None: ...


class ScanSink(Protocol):
    """Where every scan goes, whatever its spreads: the spread samples from M6.

    It is called on the detection path, like `OpportunitySink`.
    """

    def record(self, scan: Scan) -> None: ...


class Repository(Protocol):
    """The database. Each call writes one batch.

    When a call raises, the caller retries the whole batch later. The upsert makes that harmless
    for opportunities; an insert whose commit succeeded before the error stores its rows twice.
    """

    async def upsert_opportunities(self, rows: Sequence[OpportunityRow]) -> None:
        """Insert each opportunity, or update the stored one with the same pair and opened_at."""
        ...

    async def close_abandoned_opportunities(self) -> int:
        """Close every stored opportunity still open, at its last_seen_at, as "detector_stopped".

        Called once at startup, before anything is written: the open rows then belong to an
        earlier run, whose tracker is gone. Return how many were closed.
        """
        ...

    async def insert_spread_samples(self, rows: Sequence[SpreadSampleRow]) -> None: ...

    async def insert_processing_stats(self, rows: Sequence[ProcessingStatsRow]) -> None: ...


class Metrics(Protocol):
    """What the detector counts and measures."""

    def book_received(self, exchange: str, symbol: str) -> None: ...

    def book_out_of_order(self, exchange: str, symbol: str) -> None: ...

    def trade_received(self, exchange: str, symbol: str) -> None: ...

    def message_dropped(self, kind: MessageKind, reason: DropReason) -> None: ...

    def lag(self, kind: MessageKind, exchange: str, seconds: float) -> None:
        """Record how long after the exchange's timestamp a message reached the detector."""
        ...

    def detection_duration(self, seconds: float) -> None:
        """Record how long the detector took to process one book."""
        ...

    def opportunity_opened(self, pair: Pair) -> None: ...
