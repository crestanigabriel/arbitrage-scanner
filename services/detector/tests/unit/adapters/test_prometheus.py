from prometheus_client import CollectorRegistry

from detector.adapters.prometheus import PrometheusMetrics
from detector.domain.detection import Pair


def value(registry: CollectorRegistry, name: str, **labels: str) -> float | None:
    return registry.get_sample_value(name, labels)


def test_counters_and_histograms() -> None:
    registry = CollectorRegistry()
    m = PrometheusMetrics(registry)

    m.book_received("kraken", "BTC-USD")
    m.book_received("kraken", "BTC-USD")
    m.book_out_of_order("kraken", "BTC-USD")
    m.trade_received("coinbase", "BTC-USD")
    m.message_dropped("book", "unknown_exchange")
    m.lag("book", "kraken", 0.04)
    m.lag("trade", "coinbase", 0.2)
    m.detection_duration(0.0003)
    m.opportunity_opened(Pair("BTC-USD", "kraken", "coinbase"))

    book = {"exchange": "kraken", "symbol": "BTC-USD"}
    assert value(registry, "books_received_total", **book) == 2
    assert value(registry, "books_out_of_order_total", **book) == 1
    assert value(registry, "trades_received_total", exchange="coinbase", symbol="BTC-USD") == 1
    assert value(registry, "messages_dropped_total", kind="book", reason="unknown_exchange") == 1
    assert value(registry, "end_to_end_lag_seconds_count", kind="book", exchange="kraken") == 1
    assert value(registry, "end_to_end_lag_seconds_sum", kind="trade", exchange="coinbase") == 0.2
    assert value(registry, "detection_duration_seconds_bucket", le="0.0005") == 1
    assert value(registry, "detection_duration_seconds_bucket", le="0.00025") == 0
    assert (
        value(
            registry,
            "opportunities_opened_total",
            symbol="BTC-USD",
            buy_exchange="kraken",
            sell_exchange="coinbase",
        )
        == 1
    )


def test_registries_are_independent() -> None:
    first, second = CollectorRegistry(), CollectorRegistry()
    PrometheusMetrics(first).book_received("kraken", "BTC-USD")
    PrometheusMetrics(second)

    assert value(second, "books_received_total", exchange="kraken", symbol="BTC-USD") is None
