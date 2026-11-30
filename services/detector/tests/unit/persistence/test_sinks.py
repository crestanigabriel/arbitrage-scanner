import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from builders import PAIR, T0, opportunity
from detector.domain.detection import Evaluation, Pair, Scan, Stale
from detector.domain.tracker import Closed, Opened
from detector.persistence.rows import ProcessingStatsRow
from detector.persistence.sinks import (
    FanOutSink,
    RepositoryOpportunitySink,
    SpreadSampler,
    StatsRollup,
)
from fakes import FakeClock, FakeMetrics, FakeRows, FakeSink

REVERSE = Pair("BTC-USD", "coinbase", "kraken")
ETH = Pair("ETH-USD", "kraken", "coinbase")


def scan(at: datetime, *pairs: Pair, symbol: str = "BTC-USD") -> Scan:
    """A scan whose evaluations are all stale, aged by the scan time to tell them apart."""
    age = at - T0
    return Scan(
        symbol,
        at,
        tuple(Evaluation(p, Stale(p.buy_exchange, age), None, None) for p in pairs),
    )


def ms(n: int) -> timedelta:
    return timedelta(milliseconds=n)


def test_the_repository_sink_submits_each_event_as_a_row() -> None:
    rows = FakeRows()
    sink = RepositoryOpportunitySink(rows)
    opp = opportunity()

    sink.record(Opened(opp))
    sink.record(Closed(opp, "gone"))

    assert [r.close_reason for r in rows.opportunities] == [None, "gone"]
    assert {r.key for r in rows.opportunities} == {(PAIR, T0)}


def test_open_opportunities_can_be_stored_with_their_current_state() -> None:
    rows = FakeRows()
    opp = opportunity()

    RepositoryOpportunitySink(rows).record_open([opp])

    [row] = rows.opportunities
    assert (row.closed_at, row.close_reason) == (None, None)
    assert (row.last_seen_at, row.observations) == (opp.last_seen_at, opp.observations)


def test_fan_out_records_every_event_in_every_sink() -> None:
    first, second = FakeSink(), FakeSink()
    event = Opened(opportunity())

    FanOutSink(first, second).record(event)

    assert first.events == second.events == [event]


def test_the_sampler_keeps_the_last_evaluation_of_each_second_per_pair() -> None:
    rows = FakeRows()
    sampler = SpreadSampler(rows, timedelta(seconds=1))
    # T0 is on a whole second.
    sampler.record(scan(T0, PAIR, REVERSE))
    sampler.record(scan(T0 + ms(400), PAIR, REVERSE))
    sampler.record(scan(T0 + ms(999), PAIR))
    assert rows.samples == []  # the second is not over

    sampler.record(scan(T0 + ms(1000), PAIR, REVERSE))
    sampler.record(scan(T0 + ms(3500), PAIR))  # a second without a scan has no sample

    assert [(r.buy_exchange, r.time) for r in rows.samples] == [
        ("kraken", T0 + ms(999)),
        ("coinbase", T0 + ms(400)),
        ("kraken", T0 + ms(1000)),
    ]
    assert {r.outcome for r in rows.samples} == {"stale"}

    sampler.flush()
    assert [(r.buy_exchange, r.time) for r in rows.samples[3:]] == [
        ("kraken", T0 + ms(3500)),
        ("coinbase", T0 + ms(1000)),
    ]
    sampler.flush()
    assert len(rows.samples) == 5


def test_the_sampler_keeps_symbols_apart() -> None:
    rows = FakeRows()
    sampler = SpreadSampler(rows, timedelta(seconds=1))
    sampler.record(scan(T0, PAIR))
    sampler.record(scan(T0 + ms(500), ETH, symbol="ETH-USD"))

    sampler.record(scan(T0 + ms(1200), PAIR))

    assert [r.symbol for r in rows.samples] == ["BTC-USD"]


class Rollup:
    def __init__(self, interval: timedelta = timedelta(seconds=10)) -> None:
        self.clock = FakeClock(T0)
        self.inner = FakeMetrics()
        self.rows = FakeRows()
        self.rollup = StatsRollup(self.inner, self.rows, self.clock, interval)


def test_the_rollup_passes_every_call_on() -> None:
    r = Rollup()

    r.rollup.book_received("kraken", "BTC-USD")
    r.rollup.book_out_of_order("kraken", "BTC-USD")
    r.rollup.trade_received("coinbase", "BTC-USD")
    r.rollup.message_dropped("book", "invalid")
    r.rollup.lag("book", "kraken", 0.1)
    r.rollup.detection_duration(0.0002)
    r.rollup.opportunity_opened(PAIR)

    assert r.inner.books == {("kraken", "BTC-USD"): 1}
    assert r.inner.out_of_order == {("kraken", "BTC-USD"): 1}
    assert r.inner.trades == {("coinbase", "BTC-USD"): 1}
    assert r.inner.dropped == {("book", "invalid"): 1}
    assert r.inner.lags == [("book", "kraken", 0.1)]
    assert r.inner.detection_durations == [0.0002]
    assert r.inner.opened == [PAIR]


def test_the_rollup_counts_per_window_and_submits_the_ended_ones() -> None:
    r = Rollup()
    for _ in range(3):
        r.rollup.book_received("kraken", "BTC-USD")
    r.rollup.book_out_of_order("kraken", "BTC-USD")
    r.rollup.trade_received("coinbase", "BTC-USD")
    r.clock.advance(timedelta(seconds=9))
    r.rollup.flush()
    assert r.rows.stats == []  # the window [T0, T0+10s) is still open

    r.clock.advance(timedelta(seconds=2))
    r.rollup.book_received("kraken", "BTC-USD")
    r.rollup.flush()

    assert r.rows.stats == [
        ProcessingStatsRow(T0, 10, "coinbase", "BTC-USD", 0, 1, 0),
        ProcessingStatsRow(T0, 10, "kraken", "BTC-USD", 3, 0, 1),
    ]

    r.rollup.flush(final=True)  # on shutdown, the current window too
    assert r.rows.stats[2:] == [
        ProcessingStatsRow(T0 + timedelta(seconds=10), 10, "kraken", "BTC-USD", 1, 0, 0),
    ]
    r.rollup.flush(final=True)
    assert len(r.rows.stats) == 3


def test_windows_are_aligned_to_the_epoch() -> None:
    r = Rollup(timedelta(seconds=60))
    r.clock = FakeClock(datetime(2026, 11, 24, 12, 0, 59, tzinfo=UTC))
    r.rollup = StatsRollup(r.inner, r.rows, r.clock, timedelta(seconds=60))
    r.rollup.trade_received("kraken", "BTC-USD")

    r.rollup.flush(final=True)

    assert [row.bucket_start for row in r.rows.stats] == [T0]
    assert r.rows.stats[0].interval_seconds == 60


def test_flush_every_waits_an_interval_then_flushes() -> None:
    r = Rollup()
    r.rollup.book_received("kraken", "BTC-USD")
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)
        if len(waits) == 3:
            raise asyncio.CancelledError
        r.clock.advance(timedelta(seconds=seconds))

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(r.rollup.flush_every(sleep))

    assert waits == [10.0, 10.0, 10.0]
    assert [row.books_received for row in r.rows.stats] == [1]


@pytest.mark.parametrize("interval", [timedelta(0), timedelta(milliseconds=1500)])
def test_the_rollup_wants_whole_seconds(interval: timedelta) -> None:
    with pytest.raises(ValueError, match="whole number of seconds"):
        StatsRollup(FakeMetrics(), FakeRows(), FakeClock(T0), interval)


def test_the_sampler_wants_a_positive_interval() -> None:
    with pytest.raises(ValueError, match="positive"):
        SpreadSampler(FakeRows(), timedelta(0))
