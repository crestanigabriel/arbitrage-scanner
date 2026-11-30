"""Fakes for the detector's ports."""

from collections import Counter
from datetime import datetime, timedelta

from detector.domain.detection import Pair
from detector.domain.tracker import Event
from detector.ports import DropReason, MessageKind


class FakeClock:
    """A `detector.ports.Clock` whose time moves only when a test says so."""

    def __init__(self, start: datetime) -> None:
        self._now = start

    def now(self) -> datetime:
        return self._now

    def advance(self, d: timedelta) -> None:
        self._now += d


class FakeMonotonic:
    """A monotonic time source in seconds that moves `step` after each reading."""

    def __init__(self, step: float = 0.0) -> None:
        self.seconds = 0.0
        self.step = step

    def __call__(self) -> float:
        now = self.seconds
        self.seconds += self.step
        return now


class FakeMetrics:
    """A `detector.ports.Metrics` that records every call."""

    def __init__(self) -> None:
        self.books: Counter[tuple[str, str]] = Counter()
        self.out_of_order: Counter[tuple[str, str]] = Counter()
        self.trades: Counter[tuple[str, str]] = Counter()
        self.dropped: Counter[tuple[MessageKind, DropReason]] = Counter()
        self.lags: list[tuple[MessageKind, str, float]] = []
        self.detection_durations: list[float] = []
        self.opened: list[Pair] = []

    def book_received(self, exchange: str, symbol: str) -> None:
        self.books[exchange, symbol] += 1

    def book_out_of_order(self, exchange: str, symbol: str) -> None:
        self.out_of_order[exchange, symbol] += 1

    def trade_received(self, exchange: str, symbol: str) -> None:
        self.trades[exchange, symbol] += 1

    def message_dropped(self, kind: MessageKind, reason: DropReason) -> None:
        self.dropped[kind, reason] += 1

    def lag(self, kind: MessageKind, exchange: str, seconds: float) -> None:
        self.lags.append((kind, exchange, seconds))

    def detection_duration(self, seconds: float) -> None:
        self.detection_durations.append(seconds)

    def opportunity_opened(self, pair: Pair) -> None:
        self.opened.append(pair)


class FakeSink:
    """A `detector.ports.OpportunitySink` that keeps the events."""

    def __init__(self) -> None:
        self.events: list[Event] = []

    def record(self, event: Event) -> None:
        self.events.append(event)
