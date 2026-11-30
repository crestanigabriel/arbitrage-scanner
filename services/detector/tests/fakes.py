"""Fakes for the detector's ports."""

import asyncio
from collections import Counter
from collections.abc import Sequence
from datetime import datetime, timedelta

from detector.domain.detection import Pair, Scan
from detector.domain.tracker import Event
from detector.persistence.rows import (
    OpportunityRow,
    ProcessingStatsRow,
    SpreadSampleRow,
    Table,
)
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


class FakeScanSink:
    """A `detector.ports.ScanSink` that keeps the scans."""

    def __init__(self) -> None:
        self.scans: list[Scan] = []

    def record(self, scan: Scan) -> None:
        self.scans.append(scan)


class FakeRows:
    """The writer as the sinks see it: keeps every row submitted."""

    def __init__(self) -> None:
        self.opportunities: list[OpportunityRow] = []
        self.samples: list[SpreadSampleRow] = []
        self.stats: list[ProcessingStatsRow] = []

    def submit_opportunity(self, row: OpportunityRow) -> None:
        self.opportunities.append(row)

    def submit_spread_sample(self, row: SpreadSampleRow) -> None:
        self.samples.append(row)

    def submit_processing_stats(self, row: ProcessingStatsRow) -> None:
        self.stats.append(row)


class FakeRepository:
    """A `detector.ports.Repository` that keeps each batch written.

    `failures[table]` writes of a table fail before they succeed again. While `blocked` is set,
    every write waits for `release` first.
    """

    def __init__(self) -> None:
        self.batches: dict[Table, list[list[object]]] = {
            "opportunities": [],
            "spread_samples": [],
            "processing_stats": [],
        }
        self.failures: Counter[Table] = Counter()
        self.blocked = False
        self.release = asyncio.Event()
        self.abandoned = 0  # open opportunities left by an earlier run

    def rows(self, table: Table) -> list[object]:
        return [row for batch in self.batches[table] for row in batch]

    async def upsert_opportunities(self, rows: Sequence[OpportunityRow]) -> None:
        await self._write("opportunities", rows)

    async def close_abandoned_opportunities(self) -> int:
        closed, self.abandoned = self.abandoned, 0
        return closed

    async def insert_spread_samples(self, rows: Sequence[SpreadSampleRow]) -> None:
        await self._write("spread_samples", rows)

    async def insert_processing_stats(self, rows: Sequence[ProcessingStatsRow]) -> None:
        await self._write("processing_stats", rows)

    async def _write(self, table: Table, rows: Sequence[object]) -> None:
        if self.blocked:
            await self.release.wait()
        if self.failures[table] > 0:
            self.failures[table] -= 1
            raise ConnectionRefusedError("database down")
        self.batches[table].append(list(rows))


class FakeWriterMetrics:
    """A `WriterMetrics` that counts per table."""

    def __init__(self) -> None:
        self.written: Counter[Table] = Counter()
        self.dropped: Counter[Table] = Counter()
        self.failed: Counter[Table] = Counter()
        self.durations: list[tuple[Table, float]] = []

    def rows_written(self, table: Table, count: int) -> None:
        self.written[table] += count

    def rows_dropped(self, table: Table, count: int) -> None:
        self.dropped[table] += count

    def write_failed(self, table: Table) -> None:
        self.failed[table] += 1

    def write_duration(self, table: Table, seconds: float) -> None:
        self.durations.append((table, seconds))
