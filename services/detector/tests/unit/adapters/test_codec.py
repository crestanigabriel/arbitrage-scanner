"""Protobuf to domain mapping, checked on the golden files the ingestor's contract tests write."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from arbscanner.marketdata.v1 import order_book_pb2, trade_pb2
from builders import levels
from detector.adapters.nats.codec import DecodeError, decode_book, decode_trade
from detector.domain.model import Book, Trade

GOLDEN_DIR = Path(__file__).resolve().parents[5] / "fixtures" / "contracts"


def golden_book() -> order_book_pb2.OrderBook:
    return order_book_pb2.OrderBook.FromString((GOLDEN_DIR / "order_book.binpb").read_bytes())


def golden_trade() -> trade_pb2.Trade:
    return trade_pb2.Trade.FromString((GOLDEN_DIR / "trade.binpb").read_bytes())


def test_decode_book() -> None:
    assert decode_book((GOLDEN_DIR / "order_book.binpb").read_bytes()) == Book(
        exchange="kraken",
        symbol="BTC-USD",
        sequence=42,
        bids=levels(("67123.4", "0.5"), ("67123.3", "1.25")),
        asks=levels(("67123.5", "0.1"), ("67124", "0.2"), ("67124.1", "0.00012")),
        exchange_ts=datetime(2026, 11, 23, 12, 0, 0, 123456, tzinfo=UTC),
        received_ts=datetime(2026, 11, 23, 12, 0, 0, 125000, tzinfo=UTC),
        published_ts=datetime(2026, 11, 23, 12, 0, 0, 126000, tzinfo=UTC),
    )


def test_decode_trade() -> None:
    assert decode_trade((GOLDEN_DIR / "trade.binpb").read_bytes()) == Trade(
        exchange="coinbase",
        symbol="BTC-USD",
        trade_id="912345678",
        price=Decimal("67150.01"),
        quantity=Decimal("0.00012"),
        taker_side="sell",
        exchange_ts=datetime(2026, 11, 23, 12, 0, 1, 500000, tzinfo=UTC),
        received_ts=datetime(2026, 11, 23, 12, 0, 1, 750000, tzinfo=UTC),
        published_ts=datetime(2026, 11, 23, 12, 0, 1, 750500, tzinfo=UTC),
    )


def test_decode_buy_side() -> None:
    msg = golden_trade()
    msg.taker_side = trade_pb2.SIDE_BUY

    assert decode_trade(msg.SerializeToString()).taker_side == "buy"


@pytest.mark.parametrize("text", ["", "-1", "1e5", "1,5", " 1", "1.", ".5", "NaN", "0", "0.000"])
def test_book_rejects_a_bad_decimal(text: str) -> None:
    msg = golden_book()
    msg.asks[1].quantity = text

    with pytest.raises(DecodeError, match=r"asks\[1\]\.quantity"):
        decode_book(msg.SerializeToString())


@pytest.mark.parametrize("field", ["exchange_ts", "received_ts", "published_ts"])
def test_book_rejects_a_missing_timestamp(field: str) -> None:
    msg = golden_book()
    msg.ClearField(field)

    with pytest.raises(DecodeError, match=field):
        decode_book(msg.SerializeToString())


@pytest.mark.parametrize("field", ["exchange", "symbol"])
def test_book_rejects_an_empty_key(field: str) -> None:
    msg = golden_book()
    msg.ClearField(field)

    with pytest.raises(DecodeError, match=field):
        decode_book(msg.SerializeToString())


def test_trade_rejects_an_unspecified_side() -> None:
    msg = golden_trade()
    msg.taker_side = trade_pb2.SIDE_UNSPECIFIED

    with pytest.raises(DecodeError, match="taker side"):
        decode_trade(msg.SerializeToString())


def test_trade_rejects_a_bad_price() -> None:
    msg = golden_trade()
    msg.price = "67150,01"

    with pytest.raises(DecodeError, match="price"):
        decode_trade(msg.SerializeToString())


def test_bytes_that_are_not_protobuf_are_rejected() -> None:
    with pytest.raises(DecodeError, match="OrderBook"):
        decode_book(b"\xff\xff\xff")
