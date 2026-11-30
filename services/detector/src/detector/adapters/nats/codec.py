"""Decoding the ingestor's Protobuf messages into domain values.

This is the only place that reads the generated code. Values are checked against the contract
in proto/arbscanner/marketdata/v1: decimals match ^[0-9]+(\\.[0-9]+)?$ and are parsed exactly,
timestamps are present, and a trade has a taker side.
"""

import re
from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import Decimal

from google.protobuf.message import DecodeError as ProtobufDecodeError
from google.protobuf.message import Message

from arbscanner.marketdata.v1 import order_book_pb2, trade_pb2
from detector.domain.model import Book, Level, Side, Trade

_DECIMAL = re.compile(r"[0-9]+(\.[0-9]+)?")

_SIDES: dict[int, Side] = {trade_pb2.SIDE_BUY: "buy", trade_pb2.SIDE_SELL: "sell"}


class DecodeError(ValueError):
    """A message that is not valid under the contract."""


def decode_book(data: bytes) -> Book:
    """Decode an `OrderBook` message."""
    msg = order_book_pb2.OrderBook()
    _parse(msg, data, "OrderBook")
    return Book(
        exchange=_required(msg.exchange, "exchange"),
        symbol=_required(msg.symbol, "symbol"),
        sequence=msg.sequence,
        bids=_levels(msg.bids, "bids"),
        asks=_levels(msg.asks, "asks"),
        exchange_ts=_timestamp(msg, "exchange_ts"),
        received_ts=_timestamp(msg, "received_ts"),
        published_ts=_timestamp(msg, "published_ts"),
    )


def decode_trade(data: bytes) -> Trade:
    """Decode a `Trade` message."""
    msg = trade_pb2.Trade()
    _parse(msg, data, "Trade")
    side = _SIDES.get(msg.taker_side)
    if side is None:
        raise DecodeError(f"trade {msg.trade_id!r}: no taker side ({msg.taker_side})")
    return Trade(
        exchange=_required(msg.exchange, "exchange"),
        symbol=_required(msg.symbol, "symbol"),
        trade_id=_required(msg.trade_id, "trade_id"),
        price=_positive(msg.price, "price"),
        quantity=_positive(msg.quantity, "quantity"),
        taker_side=side,
        exchange_ts=_timestamp(msg, "exchange_ts"),
        received_ts=_timestamp(msg, "received_ts"),
        published_ts=_timestamp(msg, "published_ts"),
    )


def _parse(msg: Message, data: bytes, name: str) -> None:
    try:
        msg.ParseFromString(data)
    except ProtobufDecodeError as e:
        raise DecodeError(f"not an encoded {name}: {e}") from e


def _required(value: str, field: str) -> str:
    if not value:
        raise DecodeError(f"{field} is empty")
    return value


def _levels(levels: Iterable[order_book_pb2.PriceLevel], side: str) -> tuple[Level, ...]:
    return tuple(
        Level(
            price=_positive(lvl.price, f"{side}[{i}].price"),
            quantity=_positive(lvl.quantity, f"{side}[{i}].quantity"),
        )
        for i, lvl in enumerate(levels)
    )


def _positive(text: str, field: str) -> Decimal:
    if not _DECIMAL.fullmatch(text):
        raise DecodeError(f"{field} is not a decimal string: {text!r}")
    value = Decimal(text)
    if value == 0:
        raise DecodeError(f"{field} is zero")
    return value


def _timestamp(msg: Message, field: str) -> datetime:
    if not msg.HasField(field):
        raise DecodeError(f"{field} is missing")
    return getattr(msg, field).ToDatetime(tzinfo=UTC)
