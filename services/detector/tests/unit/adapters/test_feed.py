"""The JetStream feed over a fake JetStream: consumers, decoding, drops and resubscription."""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, cast

import structlog
from nats.aio.msg import Msg
from nats.js.api import ConsumerConfig, DeliverPolicy

from detector.adapters.nats.feed import BOOK_SUBJECT, TRADE_SUBJECT, JetStreamFeed
from detector.domain.model import Book, Trade
from detector.ports import MarketEvent
from fakes import FakeMetrics

if TYPE_CHECKING:
    from nats.aio.client import Client

GOLDEN_DIR = Path(__file__).resolve().parents[5] / "fixtures" / "contracts"
BOOK = (GOLDEN_DIR / "order_book.binpb").read_bytes()
TRADE = (GOLDEN_DIR / "trade.binpb").read_bytes()


@dataclass
class FakeSubscription:
    subject: str
    config: ConsumerConfig
    ordered: bool
    cb: Callable[[Msg], Awaitable[None]]
    unsubscribed: bool = False

    async def unsubscribe(self) -> None:
        self.unsubscribed = True

    async def deliver(self, data: bytes) -> None:
        await self.cb(Msg(_client=cast("Client", None), subject=self.subject, data=data))


@dataclass
class FakeJetStream:
    # Subscribe calls to fail, per subject, before they succeed.
    failures: dict[str, int] = field(default_factory=dict)
    subs: list[FakeSubscription] = field(default_factory=list)

    async def subscribe(
        self,
        subject: str,
        *,
        cb: Callable[[Msg], Awaitable[None]] | None = None,
        config: ConsumerConfig | None = None,
        ordered_consumer: bool = False,
    ) -> FakeSubscription:
        if self.failures.get(subject, 0) > 0:
            self.failures[subject] -= 1
            raise RuntimeError(f"no stream matches {subject}")
        assert cb is not None
        assert config is not None
        sub = FakeSubscription(subject, config, ordered_consumer, cb)
        self.subs.append(sub)
        return sub

    def of(self, subject: str) -> list[FakeSubscription]:
        return [s for s in self.subs if s.subject == subject]

    def latest(self, subject: str) -> FakeSubscription:
        return self.of(subject)[-1]


def feed(
    js: FakeJetStream, metrics: FakeMetrics, resubscribe_after_ms: int = 1000
) -> JetStreamFeed:
    return JetStreamFeed(
        js,
        metrics,
        structlog.get_logger(),
        resubscribe_after=timedelta(milliseconds=resubscribe_after_ms),
        queue_size=16,
    )


async def until(condition: Callable[[], bool]) -> None:
    """Wait, for at most two seconds, until `condition` holds."""
    async with asyncio.timeout(2):
        while not condition():  # noqa: ASYNC110 - polls the fake's state; there is no event
            await asyncio.sleep(0.001)


async def started(events: AsyncGenerator[MarketEvent]) -> asyncio.Task[MarketEvent]:
    """Start waiting for the next event, which makes the feed subscribe."""
    task = asyncio.create_task(anext(events))
    await asyncio.sleep(0)
    return task


def test_subscribes_two_ordered_consumers() -> None:
    js, metrics = FakeJetStream(), FakeMetrics()

    async def scenario() -> None:
        events = feed(js, metrics).events()
        nxt = await started(events)
        await until(lambda: len(js.subs) == 2)
        nxt.cancel()  # cancelling the pending event closes the generator
        with contextlib.suppress(asyncio.CancelledError):
            await nxt

    asyncio.run(scenario())

    books, trades = js.subs
    assert (books.subject, books.ordered) == (BOOK_SUBJECT, True)
    assert books.config.deliver_policy == DeliverPolicy.LAST_PER_SUBJECT
    assert (trades.subject, trades.ordered) == (TRADE_SUBJECT, True)
    assert trades.config.deliver_policy == DeliverPolicy.LAST_PER_SUBJECT
    # nats-py keeps a start time when it recreates an ordered consumer, which the server rejects.
    assert books.config.opt_start_time is None
    assert trades.config.opt_start_time is None
    assert books.unsubscribed
    assert trades.unsubscribed


def test_yields_decoded_books_and_trades() -> None:
    js, metrics = FakeJetStream(), FakeMetrics()

    async def scenario() -> list[MarketEvent]:
        events = feed(js, metrics).events()
        nxt = await started(events)
        await until(lambda: len(js.subs) == 2)
        await js.latest(BOOK_SUBJECT).deliver(BOOK)
        await js.latest(TRADE_SUBJECT).deliver(TRADE)
        got = [await nxt, await anext(events)]
        await events.aclose()
        return got

    book, trade = asyncio.run(scenario())

    assert isinstance(book, Book)
    assert (book.exchange, book.sequence) == ("kraken", 42)
    assert isinstance(trade, Trade)
    assert (trade.exchange, trade.trade_id) == ("coinbase", "912345678")


def test_an_invalid_message_is_dropped_and_counted() -> None:
    js, metrics = FakeJetStream(), FakeMetrics()

    async def scenario() -> MarketEvent:
        events = feed(js, metrics).events()
        nxt = await started(events)
        await until(lambda: len(js.subs) == 2)
        await js.latest(TRADE_SUBJECT).deliver(b"\xff\xff")
        await js.latest(BOOK_SUBJECT).deliver(BOOK)
        got = await nxt
        await events.aclose()
        return got

    assert isinstance(asyncio.run(scenario()), Book)
    assert metrics.dropped == {("trade", "invalid"): 1}


def test_resubscribes_books_when_none_arrive() -> None:
    js, metrics = FakeJetStream(), FakeMetrics()

    async def scenario() -> MarketEvent:
        events = feed(js, metrics, resubscribe_after_ms=30).events()
        nxt = await started(events)
        await until(lambda: len(js.of(BOOK_SUBJECT)) == 2)
        await js.latest(BOOK_SUBJECT).deliver(BOOK)
        got = await nxt
        await events.aclose()
        return got

    assert isinstance(asyncio.run(scenario()), Book)
    first, second = js.of(BOOK_SUBJECT)
    assert first.unsubscribed
    assert second.config.deliver_policy == DeliverPolicy.LAST_PER_SUBJECT
    assert len(js.of(TRADE_SUBJECT)) == 1  # trades were fine and keep their consumer


def test_trades_alone_do_not_keep_the_books_consumer() -> None:
    # After a NATS restart the file-backed trade stream comes back but the book stream is new.
    js, metrics = FakeJetStream(), FakeMetrics()

    async def scenario() -> None:
        events = feed(js, metrics, resubscribe_after_ms=50).events()
        nxt = await started(events)
        await until(lambda: len(js.subs) == 2)

        async def trickle() -> None:
            while True:
                await js.latest(TRADE_SUBJECT).deliver(TRADE)
                await asyncio.sleep(0.005)

        async def consume() -> None:
            await nxt
            while True:
                await anext(events)

        async with asyncio.TaskGroup() as tg:
            producer = tg.create_task(trickle())
            consumer = tg.create_task(consume())
            await until(lambda: len(js.of(BOOK_SUBJECT)) == 2)
            producer.cancel()
            consumer.cancel()
        await events.aclose()

    asyncio.run(scenario())


def test_books_keep_their_consumer() -> None:
    js, metrics = FakeJetStream(), FakeMetrics()

    async def scenario() -> None:
        events = feed(js, metrics, resubscribe_after_ms=100).events()
        nxt = await started(events)
        await until(lambda: len(js.subs) == 2)
        await js.latest(BOOK_SUBJECT).deliver(BOOK)
        await nxt
        for _ in range(30):  # 30 books over about 300 ms, three times the deadline
            await js.latest(BOOK_SUBJECT).deliver(BOOK)
            await anext(events)
            await asyncio.sleep(0.01)
        await events.aclose()

    asyncio.run(scenario())

    assert len(js.of(BOOK_SUBJECT)) == 1


def test_a_failed_subscribe_is_retried_at_the_deadline() -> None:
    js = FakeJetStream(failures={BOOK_SUBJECT: 1, TRADE_SUBJECT: 1})
    metrics = FakeMetrics()

    async def scenario() -> MarketEvent:
        events = feed(js, metrics, resubscribe_after_ms=30).events()
        nxt = await started(events)
        await until(lambda: len(js.subs) == 2)
        await js.latest(TRADE_SUBJECT).deliver(TRADE)
        got = await nxt
        await events.aclose()
        return got

    assert isinstance(asyncio.run(scenario()), Trade)
    assert [s.subject for s in js.subs] == [BOOK_SUBJECT, TRADE_SUBJECT]
