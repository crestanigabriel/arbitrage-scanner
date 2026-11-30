"""The detector's `Metrics` and the writer's `WriterMetrics`, as Prometheus collectors on an
injected registry."""

from prometheus_client import CollectorRegistry, Counter, Histogram

from detector.domain.detection import Pair
from detector.persistence.rows import Table
from detector.ports import DropReason, MessageKind

_BOOK = ("exchange", "symbol")

# Processing one book: a store update and a scan of two to a few pairs, so well under 1 ms.
_DETECTION_BUCKETS = (
    0.00005,
    0.0001,
    0.00025,
    0.0005,
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
)
# From the exchange's timestamp to the detector: network, the ingestor's throttle (50 ms by
# default) and NATS. Clock skew between the exchange and this host shifts it too.
_LAG_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2.5, 5, 10)
# One batch to TimescaleDB on the same host or network: milliseconds, up to the write timeout.
_WRITE_BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)


class PrometheusMetrics:
    """Implements `detector.ports.Metrics`, the feed's `DropMetrics` and `WriterMetrics`."""

    def __init__(self, registry: CollectorRegistry) -> None:
        self._books = Counter(
            "books_received_total",
            "Order books received, per exchange and symbol.",
            _BOOK,
            registry=registry,
        )
        self._out_of_order = Counter(
            "books_out_of_order_total",
            "Order books ignored because they were published before the stored one.",
            _BOOK,
            registry=registry,
        )
        self._trades = Counter(
            "trades_received_total",
            "Trades received, per exchange and symbol.",
            _BOOK,
            registry=registry,
        )
        self._dropped = Counter(
            "messages_dropped_total",
            "Messages not used: invalid, or from an exchange without a configured fee.",
            ("kind", "reason"),
            registry=registry,
        )
        self._lag = Histogram(
            "end_to_end_lag_seconds",
            "From the exchange's timestamp to the detector, for books with a new update and"
            " for trades.",
            ("kind", "exchange"),
            buckets=_LAG_BUCKETS,
            registry=registry,
        )
        self._detection = Histogram(
            "detection_duration_seconds",
            "Time to process one book: store it, scan its symbol, update the opportunities.",
            buckets=_DETECTION_BUCKETS,
            registry=registry,
        )
        self._opened = Counter(
            "opportunities_opened_total",
            "Opportunities opened, per pair.",
            ("symbol", "buy_exchange", "sell_exchange"),
            registry=registry,
        )
        self._rows_written = Counter(
            "db_rows_written_total",
            "Rows written to the database, per table.",
            ("table",),
            registry=registry,
        )
        self._rows_dropped = Counter(
            "db_rows_dropped_total",
            "Rows dropped unwritten because the write buffer of their table was full.",
            ("table",),
            registry=registry,
        )
        self._write_errors = Counter(
            "db_write_errors_total",
            "Failed batch writes, per table. Their rows are kept and retried.",
            ("table",),
            registry=registry,
        )
        self._write_duration = Histogram(
            "db_write_duration_seconds",
            "Time to write one batch, per table, for successful writes.",
            ("table",),
            buckets=_WRITE_BUCKETS,
            registry=registry,
        )

    def book_received(self, exchange: str, symbol: str) -> None:
        self._books.labels(exchange, symbol).inc()

    def book_out_of_order(self, exchange: str, symbol: str) -> None:
        self._out_of_order.labels(exchange, symbol).inc()

    def trade_received(self, exchange: str, symbol: str) -> None:
        self._trades.labels(exchange, symbol).inc()

    def message_dropped(self, kind: MessageKind, reason: DropReason) -> None:
        self._dropped.labels(kind, reason).inc()

    def lag(self, kind: MessageKind, exchange: str, seconds: float) -> None:
        self._lag.labels(kind, exchange).observe(seconds)

    def detection_duration(self, seconds: float) -> None:
        self._detection.observe(seconds)

    def opportunity_opened(self, pair: Pair) -> None:
        self._opened.labels(pair.symbol, pair.buy_exchange, pair.sell_exchange).inc()

    def rows_written(self, table: Table, count: int) -> None:
        self._rows_written.labels(table).inc(count)

    def rows_dropped(self, table: Table, count: int) -> None:
        self._rows_dropped.labels(table).inc(count)

    def write_failed(self, table: Table) -> None:
        self._write_errors.labels(table).inc()

    def write_duration(self, table: Table, seconds: float) -> None:
        self._write_duration.labels(table).observe(seconds)
