"""Buffered, batched writes to the `Repository`, off the detection path.

Detection submits rows synchronously and never waits for the database. `run` writes what is
buffered every `flush_interval`, in batches of at most `batch_size`. A failed write keeps its
rows, the next attempt waits twice as long (up to `max_backoff`), and the other tables are
still written. So detection carries on through a database outage, and the rows arrive once it is
back.

Each table buffers at most `max_buffered` rows. Beyond that the oldest are dropped and counted:
the detector's memory stays bounded however long the outage lasts.

Opportunities are coalesced: a buffered opportunity's newer state replaces the older one, because
the database only keeps the latest state of each anyway.
"""

from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta
from itertools import islice
from math import ceil
from typing import Protocol

from structlog.typing import FilteringBoundLogger

from detector.domain.detection import Pair
from detector.persistence.rows import (
    OpportunityRow,
    ProcessingStatsRow,
    SpreadSampleRow,
    Table,
)
from detector.ports import Repository

# Seconds from an arbitrary origin that never goes backwards, such as time.perf_counter.
type Monotonic = Callable[[], float]
type Sleep = Callable[[float], Awaitable[None]]


class WriterMetrics(Protocol):
    def rows_written(self, table: Table, count: int) -> None: ...

    def rows_dropped(self, table: Table, count: int) -> None: ...

    def write_failed(self, table: Table) -> None: ...

    def write_duration(self, table: Table, seconds: float) -> None: ...


class BatchWriter:
    """Buffers rows for the `Repository` and writes them in batches."""

    def __init__(
        self,
        repository: Repository,
        metrics: WriterMetrics,
        log: FilteringBoundLogger,
        *,
        monotonic: Monotonic,
        batch_size: int,
        max_buffered: int,
        flush_interval: timedelta,
        max_backoff: timedelta,
    ) -> None:
        if batch_size <= 0 or max_buffered <= 0:
            raise ValueError("batch_size and max_buffered must be positive")
        if not timedelta(0) < flush_interval <= max_backoff:
            raise ValueError("want 0 < flush_interval <= max_backoff")
        self._repository = repository
        self._metrics = metrics
        self._log = log
        self._monotonic = monotonic
        self._batch_size = batch_size
        self._max_buffered = max_buffered
        self._flush_interval = flush_interval.total_seconds()
        self._max_backoff = max_backoff.total_seconds()
        # Insertion-ordered, oldest first. A newer state moves its opportunity to the back.
        self._opportunities: dict[tuple[Pair, datetime], OpportunityRow] = {}
        self._samples: deque[SpreadSampleRow] = deque()
        self._stats: deque[ProcessingStatsRow] = deque()
        # Tables whose last write failed, and those dropping rows: one log line each per outage.
        self._failing: set[Table] = set()
        self._dropping: set[Table] = set()

    def submit_opportunity(self, row: OpportunityRow) -> None:
        self._opportunities.pop(row.key, None)
        self._opportunities[row.key] = row
        self._trim_opportunities()

    def submit_spread_sample(self, row: SpreadSampleRow) -> None:
        self._samples.append(row)
        self._trim("spread_samples", self._samples)

    def submit_processing_stats(self, row: ProcessingStatsRow) -> None:
        self._stats.append(row)
        self._trim("processing_stats", self._stats)

    def buffered(self, table: Table) -> int:
        """How many rows of `table` wait to be written."""
        match table:
            case "opportunities":
                return len(self._opportunities)
            case "spread_samples":
                return len(self._samples)
            case "processing_stats":
                return len(self._stats)

    async def run(self, sleep: Sleep) -> None:
        """Flush every `flush_interval`, backing off after a failure, until cancelled."""
        delay = self._flush_interval
        while True:
            await sleep(delay)
            ok = await self.flush()
            delay = self._flush_interval if ok else min(delay * 2, self._max_backoff)

    async def flush(self) -> bool:
        """Write the rows buffered now. Return whether every write succeeded.

        A table whose write fails keeps its rows; the other tables are still written.
        """
        opportunities = await self._flush_opportunities()
        samples = await self._flush_rows(
            "spread_samples", self._samples, self._repository.insert_spread_samples
        )
        stats = await self._flush_rows(
            "processing_stats", self._stats, self._repository.insert_processing_stats
        )
        return opportunities and samples and stats

    async def _flush_opportunities(self) -> bool:
        for _ in range(ceil(len(self._opportunities) / self._batch_size)):
            keys = list(islice(self._opportunities, self._batch_size))
            batch = [self._opportunities.pop(key) for key in keys]
            if not await self._write("opportunities", self._repository.upsert_opportunities, batch):
                # Back to the front, except the opportunities that changed during the write: their
                # newer state is buffered already.
                newer = self._opportunities
                self._opportunities = {r.key: r for r in batch if r.key not in newer} | newer
                self._trim_opportunities()
                return False
        return True

    async def _flush_rows[R](
        self,
        table: Table,
        buffer: deque[R],
        write: Callable[[Sequence[R]], Awaitable[None]],
    ) -> bool:
        for _ in range(ceil(len(buffer) / self._batch_size)):
            batch = [buffer.popleft() for _ in range(min(self._batch_size, len(buffer)))]
            if not await self._write(table, write, batch):
                buffer.extendleft(reversed(batch))
                self._trim(table, buffer)
                return False
        return True

    async def _write[R](
        self,
        table: Table,
        write: Callable[[Sequence[R]], Awaitable[None]],
        batch: Sequence[R],
    ) -> bool:
        start = self._monotonic()
        try:
            await write(batch)
        except Exception as e:  # whatever the cause, the rows are kept and retried
            self._metrics.write_failed(table)
            if table not in self._failing:
                self._failing.add(table)
                self._log.warning(
                    "database write failed, retrying", table=table, rows=len(batch), error=repr(e)
                )
            return False
        self._metrics.write_duration(table, self._monotonic() - start)
        self._metrics.rows_written(table, len(batch))
        if table in self._failing:
            self._failing.discard(table)
            self._dropping.discard(table)
            self._log.info("database writes recovered", table=table)
        return True

    def _trim[R](self, table: Table, buffer: deque[R]) -> None:
        excess = len(buffer) - self._max_buffered
        if excess > 0:
            for _ in range(excess):
                buffer.popleft()
            self._dropped(table, excess)

    def _trim_opportunities(self) -> None:
        excess = len(self._opportunities) - self._max_buffered
        if excess > 0:
            for key in list(islice(self._opportunities, excess)):
                del self._opportunities[key]
            self._dropped("opportunities", excess)

    def _dropped(self, table: Table, count: int) -> None:
        self._metrics.rows_dropped(table, count)
        if table not in self._dropping:
            self._dropping.add(table)
            self._log.warning(
                "database buffer full, dropping the oldest rows",
                table=table,
                max_buffered=self._max_buffered,
            )
