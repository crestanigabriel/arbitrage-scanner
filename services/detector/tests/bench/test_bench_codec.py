"""Benchmark of decoding an order book from its Protobuf bytes, done for every book received.

`make bench` times it. Under `make test` it runs once, untimed, as a plain test.
"""

from pathlib import Path

from pytest_benchmark.fixture import BenchmarkFixture

from arbscanner.marketdata.v1 import order_book_pb2
from detector.adapters.nats.codec import decode_book

DEPTH = 50  # the ingestor's default BOOK_DEPTH

GOLDEN_BOOK = Path(__file__).resolve().parents[4] / "fixtures" / "contracts" / "order_book.binpb"


def encoded_book() -> bytes:
    """The golden book, with DEPTH levels a side as the ingestor publishes them by default."""
    msg = order_book_pb2.OrderBook.FromString(GOLDEN_BOOK.read_bytes())
    del msg.bids[:]
    del msg.asks[:]
    for i in range(DEPTH):
        msg.bids.add(price=f"{59_999.5 - i / 2}", quantity="0.02000000")
        msg.asks.add(price=f"{60_000.5 + i / 2}", quantity="0.02000000")
    return msg.SerializeToString()


def test_decode_book(benchmark: BenchmarkFixture) -> None:
    data = encoded_book()

    decoded = benchmark(decode_book, data)

    assert (len(decoded.bids), len(decoded.asks)) == (DEPTH, DEPTH)
