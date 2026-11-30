"""The ports that turn detection into rows: opportunities, spread samples, processing stats.

Each hands its rows to a writer, which buffers them, so none of them does IO or waits.
"""

from collections import Counter
from collections.abc import Awaitable, Callable, Iterable
from datetime import UTC, datetime, timedelta
from typing import Protocol

from detector.domain.detection import Evaluation, Pair, Scan
from detector.domain.tracker import Event, Opportunity
from detector.persistence.rows import (
    OpportunityRow,
    ProcessingStatsRow,
    SpreadSampleRow,
    open_opportunity_row,
    opportunity_row,
    spread_sample_row,
)
from detector.ports import Clock, DropReason, MessageKind, Metrics, OpportunitySink

type Sleep = Callable[[float], Awaitable[None]]

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class OpportunityRows(Protocol):
    """`BatchWriter` implements it."""

    def submit_opportunity(self, row: OpportunityRow) -> None: ...


class SampleRows(Protocol):
    """`BatchWriter` implements it."""

    def submit_spread_sample(self, row: SpreadSampleRow) -> None: ...


class StatsRows(Protocol):
    """`BatchWriter` implements it."""

    def submit_processing_stats(self, row: ProcessingStatsRow) -> None: ...


class RepositoryOpportunitySink:
    """An `OpportunitySink` that stores every lifecycle event as the opportunity's latest state."""

    def __init__(self, rows: OpportunityRows) -> None:
        self._rows = rows

    def record(self, event: Event) -> None:
        self._rows.submit_opportunity(opportunity_row(event))

    def record_open(self, opportunities: Iterable[Opportunity]) -> None:
        """Store the current state of `opportunities`, all open, for example on shutdown.

        Between two events a stored opportunity's `last_seen_at` and `observations` lag. Once the
        detector stops, the next start closes it at its stored `last_seen_at`.
        """
        for opp in opportunities:
            self._rows.submit_opportunity(open_opportunity_row(opp))


class FanOutSink:
    """An `OpportunitySink` that passes every event to each of `sinks`, in order."""

    def __init__(self, *sinks: OpportunitySink) -> None:
        self._sinks = sinks

    def record(self, event: Event) -> None:
        for sink in self._sinks:
            sink.record(event)


class SpreadSampler:
    """A `ScanSink` that keeps one sample per pair and `interval`: the last evaluation in it.

    Intervals are aligned to the Unix epoch and taken from each scan's own time. A sample is
    submitted when the first scan of a later interval arrives, or by `flush`. The service scans
    every symbol at least once a second, so with a 1 s interval a sample lags by about a second.
    """

    def __init__(self, rows: SampleRows, interval: timedelta) -> None:
        if interval <= timedelta(0):
            raise ValueError(f"interval must be positive, got {interval}")
        self._rows = rows
        self._interval = interval
        # Per pair: the interval of the latest evaluation, its scan time and the evaluation.
        self._latest: dict[Pair, tuple[int, datetime, Evaluation]] = {}

    def record(self, scan: Scan) -> None:
        bucket = (scan.at - _EPOCH) // self._interval
        for evaluation in scan.evaluations:
            previous = self._latest.get(evaluation.pair)
            if previous is not None and previous[0] != bucket:
                self._submit(previous)
            self._latest[evaluation.pair] = (bucket, scan.at, evaluation)

    def flush(self) -> None:
        """Submit the latest sample of every pair, for example on shutdown."""
        for latest in self._latest.values():
            self._submit(latest)
        self._latest.clear()

    def _submit(self, latest: tuple[int, datetime, Evaluation]) -> None:
        _, at, evaluation = latest
        self._rows.submit_spread_sample(spread_sample_row(at, evaluation))


class StatsRollup:
    """A `Metrics` decorator that also counts, per window, what the detector processed.

    Every call goes on to `inner`. Books received, trades received and out-of-order books are
    also counted per exchange, symbol and `interval` window, aligned to the Unix epoch.
    `flush` submits every window that has ended as `processing_stats` rows.
    """

    def __init__(self, inner: Metrics, rows: StatsRows, clock: Clock, interval: timedelta) -> None:
        if interval < timedelta(seconds=1) or interval % timedelta(seconds=1):
            raise ValueError(f"interval must be a whole number of seconds, got {interval}")
        self._inner = inner
        self._rows = rows
        self._clock = clock
        self._interval = interval
        self._books: Counter[tuple[int, str, str]] = Counter()
        self._trades: Counter[tuple[int, str, str]] = Counter()
        self._out_of_order: Counter[tuple[int, str, str]] = Counter()

    def book_received(self, exchange: str, symbol: str) -> None:
        self._inner.book_received(exchange, symbol)
        self._books[self._window(), exchange, symbol] += 1

    def book_out_of_order(self, exchange: str, symbol: str) -> None:
        self._inner.book_out_of_order(exchange, symbol)
        self._out_of_order[self._window(), exchange, symbol] += 1

    def trade_received(self, exchange: str, symbol: str) -> None:
        self._inner.trade_received(exchange, symbol)
        self._trades[self._window(), exchange, symbol] += 1

    def message_dropped(self, kind: MessageKind, reason: DropReason) -> None:
        self._inner.message_dropped(kind, reason)

    def lag(self, kind: MessageKind, exchange: str, seconds: float) -> None:
        self._inner.lag(kind, exchange, seconds)

    def detection_duration(self, seconds: float) -> None:
        self._inner.detection_duration(seconds)

    def opportunity_opened(self, pair: Pair) -> None:
        self._inner.opportunity_opened(pair)

    def flush(self, *, final: bool = False) -> None:
        """Submit the windows that have ended, or with `final` every window, the current too."""
        current = self._window()
        keys = self._books.keys() | self._trades.keys() | self._out_of_order.keys()
        seconds = int(self._interval.total_seconds())
        for key in sorted(keys):
            window, exchange, symbol = key
            if window >= current and not final:
                continue
            self._rows.submit_processing_stats(
                ProcessingStatsRow(
                    bucket_start=_EPOCH + window * self._interval,
                    interval_seconds=seconds,
                    exchange=exchange,
                    symbol=symbol,
                    books_received=self._books.pop(key, 0),
                    trades_received=self._trades.pop(key, 0),
                    books_out_of_order=self._out_of_order.pop(key, 0),
                )
            )

    async def flush_every(self, sleep: Sleep) -> None:
        """Call `flush` every `interval`, until the task is cancelled."""
        seconds = self._interval.total_seconds()
        while True:
            await sleep(seconds)
            self.flush()

    def _window(self) -> int:
        return (self._clock.now() - _EPOCH) // self._interval
