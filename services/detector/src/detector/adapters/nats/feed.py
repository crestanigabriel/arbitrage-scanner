"""The `MarketFeed` over NATS JetStream.

Books and trades are read through two ephemeral ordered consumers, each starting from the last
message of every subject: a detector that starts has every book, and the last trade of every
book, at once. The streams belong to the ingestor, which creates them; the detector only reads.

An ordered consumer recovers from a gap by resuming after the last stream sequence it saw. That
works for MD_TRADES, which is file-backed and survives a NATS restart. It fails for MD_BOOKS,
which is memory-backed: a NATS restart loses it, and the new stream numbers its messages from 1
again. The ingestor republishes every book at least once per keepalive, so the feed treats
`resubscribe_after` without a book as a lost consumer and starts a new one. The same deadline
retries a subscription that failed, for example because the ingestor hasn't created the streams
yet.

Neither consumer may set a start time: nats-py keeps it when it recreates an ordered consumer
from a sequence, and the server rejects that pair.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import timedelta
from typing import Protocol

from nats.aio.msg import Msg
from nats.js.api import ConsumerConfig, DeliverPolicy
from structlog.typing import FilteringBoundLogger

from detector.adapters.nats.codec import DecodeError, decode_book, decode_trade
from detector.ports import DropReason, MarketEvent, MessageKind

BOOK_SUBJECT = "md.book.>"
TRADE_SUBJECT = "md.trade.>"


class Subscription(Protocol):
    async def unsubscribe(self) -> None: ...


class JetStream(Protocol):
    """The part of nats-py's `JetStreamContext` the feed uses."""

    async def subscribe(
        self,
        subject: str,
        *,
        cb: Callable[[Msg], Awaitable[None]] | None = None,
        config: ConsumerConfig | None = None,
        ordered_consumer: bool = False,
    ) -> Subscription: ...


class DropMetrics(Protocol):
    def message_dropped(self, kind: MessageKind, reason: DropReason) -> None: ...


class JetStreamFeed:
    """Yields the books and trades the ingestor publishes, decoded into domain values."""

    def __init__(
        self,
        js: JetStream,
        metrics: DropMetrics,
        log: FilteringBoundLogger,
        *,
        resubscribe_after: timedelta,
        queue_size: int,
    ) -> None:
        self._js = js
        self._metrics = metrics
        self._log = log
        self._resubscribe_after = resubscribe_after.total_seconds()
        self._queue_size = queue_size

    async def events(self) -> AsyncGenerator[MarketEvent]:
        loop = asyncio.get_running_loop()
        # Messages wait here between the NATS callbacks and the consumer of events(). When it is
        # full, the callbacks wait, and JetStream flow control holds back the server.
        queue: asyncio.Queue[tuple[MessageKind, bytes]] = asyncio.Queue(self._queue_size)
        books = await self._subscribe_books(queue)
        trades = await self._subscribe_trades(queue)
        try:
            deadline = loop.time() + self._resubscribe_after
            while True:
                try:
                    async with asyncio.timeout_at(deadline):
                        kind, data = await queue.get()
                except TimeoutError:
                    self._log.warning(
                        "no books received, resubscribing",
                        after_seconds=self._resubscribe_after,
                    )
                    await self._unsubscribe(books)
                    books = await self._subscribe_books(queue)
                    if trades is None:
                        trades = await self._subscribe_trades(queue)
                    deadline = loop.time() + self._resubscribe_after
                    continue
                if kind == "book":
                    deadline = loop.time() + self._resubscribe_after
                if (event := self._decode(kind, data)) is not None:
                    yield event
        finally:
            await self._unsubscribe(books)
            await self._unsubscribe(trades)

    def _decode(self, kind: MessageKind, data: bytes) -> MarketEvent | None:
        try:
            return decode_book(data) if kind == "book" else decode_trade(data)
        except DecodeError as e:
            self._metrics.message_dropped(kind, "invalid")
            self._log.warning("invalid message dropped", kind=kind, error=str(e))
            return None

    async def _subscribe_books(
        self, queue: asyncio.Queue[tuple[MessageKind, bytes]]
    ) -> Subscription | None:
        config = ConsumerConfig(deliver_policy=DeliverPolicy.LAST_PER_SUBJECT)
        return await self._subscribe(BOOK_SUBJECT, "book", config, queue)

    async def _subscribe_trades(
        self, queue: asyncio.Queue[tuple[MessageKind, bytes]]
    ) -> Subscription | None:
        config = ConsumerConfig(deliver_policy=DeliverPolicy.LAST_PER_SUBJECT)
        return await self._subscribe(TRADE_SUBJECT, "trade", config, queue)

    async def _subscribe(
        self,
        subject: str,
        kind: MessageKind,
        config: ConsumerConfig,
        queue: asyncio.Queue[tuple[MessageKind, bytes]],
    ) -> Subscription | None:
        async def deliver(msg: Msg) -> None:
            await queue.put((kind, msg.data))

        try:
            sub = await self._js.subscribe(
                subject, cb=deliver, config=config, ordered_consumer=True
            )
        except Exception as e:  # any failure is retried at the next deadline
            self._log.warning("subscribe failed", subject=subject, error=repr(e))
            return None
        policy = config.deliver_policy.value if config.deliver_policy else None
        self._log.info("subscribed", subject=subject, deliver_policy=policy)
        return sub

    async def _unsubscribe(self, sub: Subscription | None) -> None:
        if sub is None:
            return
        try:
            await sub.unsubscribe()
        except Exception as e:  # the connection may already be gone; nothing to undo
            self._log.debug("unsubscribe failed", error=repr(e))
