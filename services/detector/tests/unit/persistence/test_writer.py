"""The batch writer over a fake repository: batching, coalescing, retries, backoff and bounds."""

import asyncio
from datetime import timedelta

import pytest
import structlog
from structlog.testing import capture_logs

from builders import T0, opportunity_row, sample_row, stats_row
from detector.persistence.writer import BatchWriter
from fakes import FakeMonotonic, FakeRepository, FakeWriterMetrics


class Harness:
    def __init__(self, *, batch_size: int = 1000, max_buffered: int = 1000) -> None:
        self.repo = FakeRepository()
        self.metrics = FakeWriterMetrics()
        self.writer = BatchWriter(
            self.repo,
            self.metrics,
            structlog.get_logger(),
            monotonic=FakeMonotonic(step=0.002),
            batch_size=batch_size,
            max_buffered=max_buffered,
            flush_interval=timedelta(seconds=1),
            max_backoff=timedelta(seconds=4),
        )

    def flush(self) -> bool:
        return asyncio.run(self.writer.flush())


def seconds(n: int) -> timedelta:
    return timedelta(seconds=n)


def test_rows_are_written_in_batches() -> None:
    h = Harness(batch_size=2)
    samples = [sample_row(T0 + seconds(i)) for i in range(5)]
    for row in samples:
        h.writer.submit_spread_sample(row)
    h.writer.submit_processing_stats(stats_row())

    assert h.flush()

    assert [len(b) for b in h.repo.batches["spread_samples"]] == [2, 2, 1]
    assert h.repo.rows("spread_samples") == samples
    assert h.repo.rows("processing_stats") == [stats_row()]
    assert h.metrics.written == {"spread_samples": 5, "processing_stats": 1}
    assert h.metrics.durations == [("spread_samples", 0.002)] * 3 + [("processing_stats", 0.002)]
    assert h.writer.buffered("spread_samples") == 0


def test_an_empty_flush_writes_nothing() -> None:
    h = Harness()

    assert h.flush()

    assert h.repo.batches == {"opportunities": [], "spread_samples": [], "processing_stats": []}


def test_only_the_latest_state_of_an_opportunity_is_written() -> None:
    h = Harness()
    first, other = T0, T0 + seconds(1)
    h.writer.submit_opportunity(opportunity_row(first, observations=1))
    h.writer.submit_opportunity(opportunity_row(other))
    h.writer.submit_opportunity(opportunity_row(first, observations=2))

    assert h.writer.buffered("opportunities") == 2
    assert h.flush()

    # A newer state moves its opportunity to the back.
    assert h.repo.rows("opportunities") == [
        opportunity_row(other),
        opportunity_row(first, observations=2),
    ]


def test_a_failed_write_keeps_its_rows_and_the_other_tables_are_written() -> None:
    h = Harness()
    h.repo.failures["spread_samples"] = 2
    samples = [sample_row(T0 + seconds(i)) for i in range(3)]
    for row in samples:
        h.writer.submit_spread_sample(row)
    h.writer.submit_processing_stats(stats_row())

    with capture_logs() as logs:
        assert not h.flush()
        assert not h.flush()
        assert h.flush()

    assert h.repo.rows("spread_samples") == samples
    assert h.repo.rows("processing_stats") == [stats_row()]
    assert h.metrics.failed == {"spread_samples": 2}
    assert h.metrics.written == {"spread_samples": 3, "processing_stats": 1}
    # One warning per outage, and one line when it ends.
    assert [(log["log_level"], log["event"]) for log in logs] == [
        ("warning", "database write failed, retrying"),
        ("info", "database writes recovered"),
    ]


def test_rows_of_a_failed_write_go_back_before_the_rows_submitted_meanwhile() -> None:
    h = Harness(batch_size=2)
    old = [sample_row(T0 + seconds(i)) for i in range(2)]
    new = sample_row(T0 + seconds(2))
    for row in old:
        h.writer.submit_spread_sample(row)

    async def scenario() -> None:
        h.repo.blocked = True
        h.repo.failures["spread_samples"] = 1
        flush = asyncio.create_task(h.writer.flush())
        await asyncio.sleep(0)  # the write is in flight
        h.writer.submit_spread_sample(new)
        h.repo.release.set()
        assert not await flush
        h.repo.blocked = False
        assert await h.writer.flush()

    asyncio.run(scenario())

    assert h.repo.rows("spread_samples") == [*old, new]


def test_an_opportunity_that_changed_during_a_failed_write_keeps_its_newer_state() -> None:
    h = Harness()
    changed, unchanged = T0, T0 + seconds(1)
    h.writer.submit_opportunity(opportunity_row(changed, observations=1))
    h.writer.submit_opportunity(opportunity_row(unchanged))
    newer = opportunity_row(changed, observations=2, close_reason="below_threshold")

    async def scenario() -> None:
        h.repo.blocked = True
        h.repo.failures["opportunities"] = 1
        flush = asyncio.create_task(h.writer.flush())
        await asyncio.sleep(0)
        h.writer.submit_opportunity(newer)
        h.repo.release.set()
        assert not await flush
        h.repo.blocked = False
        assert await h.writer.flush()

    asyncio.run(scenario())

    assert h.repo.rows("opportunities") == [opportunity_row(unchanged), newer]


def test_a_full_buffer_drops_its_oldest_rows() -> None:
    h = Harness(max_buffered=3)
    samples = [sample_row(T0 + seconds(i)) for i in range(5)]

    with capture_logs() as logs:
        for row in samples:
            h.writer.submit_spread_sample(row)
        for i in range(4):
            h.writer.submit_opportunity(opportunity_row(T0 + seconds(i)))

    assert h.writer.buffered("spread_samples") == 3
    assert h.metrics.dropped == {"spread_samples": 2, "opportunities": 1}
    assert [log["table"] for log in logs if log["log_level"] == "warning"] == [
        "spread_samples",
        "opportunities",
    ]
    assert h.flush()
    assert h.repo.rows("spread_samples") == samples[2:]
    assert h.repo.rows("opportunities") == [opportunity_row(T0 + seconds(i)) for i in (1, 2, 3)]


def test_a_failed_write_that_overfills_the_buffer_drops_the_oldest() -> None:
    h = Harness(batch_size=2, max_buffered=3)
    old = [sample_row(T0 + seconds(i)) for i in range(2)]
    new = [sample_row(T0 + seconds(i)) for i in range(2, 4)]
    for row in old:
        h.writer.submit_spread_sample(row)

    async def scenario() -> None:
        h.repo.blocked = True
        h.repo.failures["spread_samples"] = 1
        flush = asyncio.create_task(h.writer.flush())
        await asyncio.sleep(0)
        for row in new:
            h.writer.submit_spread_sample(row)
        h.repo.release.set()
        assert not await flush
        h.repo.blocked = False
        assert await h.writer.flush()

    asyncio.run(scenario())

    assert h.repo.rows("spread_samples") == [old[1], *new]
    assert h.metrics.dropped == {"spread_samples": 1}


def test_run_flushes_every_interval_and_backs_off_after_failures() -> None:
    h = Harness()
    h.repo.failures["spread_samples"] = 3
    h.writer.submit_spread_sample(sample_row())
    waits: list[float] = []

    async def sleep(delay: float) -> None:
        waits.append(delay)
        if len(waits) == 6:
            raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(h.writer.run(sleep))

    # Fails three times, waiting twice as long each time up to 4 s, then succeeds.
    assert waits == [1.0, 2.0, 4.0, 4.0, 1.0, 1.0]
    assert h.repo.rows("spread_samples") == [sample_row()]


@pytest.mark.parametrize(
    ("batch_size", "max_buffered", "flush_s", "backoff_s", "error"),
    [
        (0, 10, 1, 4, "batch_size"),
        (10, 0, 1, 4, "max_buffered"),
        (10, 10, 0, 4, "flush_interval"),
        (10, 10, 1, 0.5, "max_backoff"),
    ],
)
def test_bad_settings_are_rejected(
    batch_size: int, max_buffered: int, flush_s: float, backoff_s: float, error: str
) -> None:
    with pytest.raises(ValueError, match=error):
        BatchWriter(
            FakeRepository(),
            FakeWriterMetrics(),
            structlog.get_logger(),
            monotonic=FakeMonotonic(),
            batch_size=batch_size,
            max_buffered=max_buffered,
            flush_interval=timedelta(seconds=flush_s),
            max_backoff=timedelta(seconds=backoff_s),
        )
