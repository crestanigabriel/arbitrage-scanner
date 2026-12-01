# ADR-005: Dependency injection by hand, at one composition root per service

- **Status:** accepted
- **Date:** 2026-12-01
- **Milestone:** M9, recording how M0 to M8 applied ARCHITECTURE_PRINCIPLES.md

## Context

[ARCHITECTURE_PRINCIPLES.md](../ARCHITECTURE_PRINCIPLES.md) makes three rules binding:
composition over inheritance, depending on abstractions, and injecting dependencies rather than
constructing them. Its test is that any concrete dependency can be swapped for a fake in a unit
test without changing the component.

It doesn't say how. Both services talk to a lot of the outside world: WebSockets, NATS
JetStream, PostgreSQL, Prometheus, the clock, the logger, the environment. Tests need to replace
all of them, and two features need to replace some of them in production too:
- record and replay (ADR-003) swap the ingestor's WebSocket transport for a recording;
- the detector writes the same events to a log and to the database.

## Decision

### Manual constructor injection, no framework

- Every component takes its dependencies as constructor arguments (`New…` in Go, `__init__` in
  Python), typed as abstractions. None reads a global, a singleton or the environment.
- Each service has one composition root that constructs every concrete type and wires them:
  `services/ingestor/cmd/ingestor/main.go` and `services/detector/src/detector/main.py`. Both say
  so in their first lines.
- No DI container (wire, fx, dependency-injector). The graphs are small (about 15 objects per
  service), so a container would add indirection and lose what a reader gets from plain code:
  the whole graph in one function, checked by the compiler or the type checker.
- Configuration is read once, validated, and passed as values: `config.Config` in Go,
  `Settings` (pydantic-settings) in Python.

### Abstractions belong to their consumer

The interface is defined by what the consumer needs, next to the consumer, and is small.

**Go** (structural interfaces, satisfied implicitly):

| Interface                                        | Consumer                    | Implementations                                         |
|--------------------------------------------------|-----------------------------|---------------------------------------------------------|
| `exchange.Conn`, `exchange.Dialer`               | `Reconnector`, the adapters | `ws` (WebSocket), `WithRecording`, `replay.Dialer`, `exchangetest` fakes |
| `exchange.MarketSource`                          | the pipeline's runner       | `kraken`, `coinbase`, wrapped by `replay.Rebase`        |
| `pipeline.Throttle`, `pipeline.Metrics`          | `pipeline`                  | `throttle.Throttle`, `metrics.Metrics`, test fakes      |
| `publish.Publisher` (and `StreamManager`, `MsgPublisher` under it) | `pipeline` | `publish.JetStream`, test fakes                        |
| `clock.Clock`, `clock.Timer`                     | throttle, pipeline, reconnect, replay | `clock.Real`, `clocktest.Fake`                 |

**Python** (`typing.Protocol`, satisfied structurally and checked by `ty`):
- `ports.py` holds the ports of the service: `Clock`, `MarketFeed`, `OpportunitySink`,
  `ScanSink`, `Repository`, `Metrics`.
- Narrower Protocols sit next to their only consumer: `Books`, `TradeHistory` and `Fees` in
  `domain/detection.py`; `BookStore`, `TradeLog`, `Scanner` and `Tracker` in `service.py`; the
  row sinks in `persistence/sinks.py`; `Pool` in the asyncpg repository; `JetStream` and
  `Subscription` in the NATS feed.
- A dependency that is one function is a callable type, not a Protocol: `Monotonic`
  (`time.perf_counter`) and `Sleep` (`asyncio.sleep`). Tests pass a fake that moves time.

The domain (`detector/domain`) imports no IO and no generated Protobuf code. A test
(`tests/unit/domain/test_boundary.py`) fails if it does.

### Swapping happens at the composition root

The same seams that make testing easy carry the production variants, with no component aware
of the choice:
- **Record and replay.** `newFeed` in `main.go` picks the `Dialer` the adapters use: the
  WebSocket dialer, the same wrapped with `exchange.WithRecording` (`RECORD_FILE`), or a
  `replay.Dialer` per exchange (`REPLAY_FILE`), whose sources are wrapped with `replay.Rebase`.
  The Kraken and Coinbase adapters are the same code in all three modes (ADR-003).
- **Fan-out.** `FanOutSink(LoggingOpportunitySink, RepositoryOpportunitySink)` gives the
  service one `OpportunitySink` that logs and stores.
- **Decorators.** `StatsRollup` is a `Metrics` that counts books and trades into
  `processing_stats` and forwards every call to `PrometheusMetrics` (ADR-002). The service
  doesn't know there are two.

### Tests inject fakes, never patch

- Go: `clocktest.Fake` (a clock and timers that move only on `Advance`), `exchangetest.Conn` and
  `exchangetest.Dialer` (scripted messages, dial results and failures), and small fakes in the
  test files that need them, such as the pipeline tests' `Publisher` and `Metrics`.
- Python: `tests/fakes.py` (`FakeClock`, `FakeMonotonic`, `FakeMetrics`, `FakeSink`,
  `FakeRepository`, …). No test patches a module or uses `unittest.mock`: a component that needs
  it is wired wrong. `monkeypatch` appears only in the config tests, to set the environment
  that `Settings` reads.
- Only the adapters at the leaves (the WebSocket `Dialer`, the JetStream publisher and feed, the
  asyncpg repository) need real infrastructure, and the integration tests (testcontainers) and
  the e2e check cover them.

### Inheritance: two exceptions, both meeting principle 1

Go has no inheritance. In Python, every class is plain or a `Protocol`, except two, which need
both reuse and substitutability:
- `Settings(BaseSettings)`: pydantic-settings reads the environment into fields declared on a
  subclass. The subclass reuses that machinery and must be a `BaseSettings` for it to work.
- `DecodeError(ValueError)`: a decoding failure is a `ValueError` for any caller that catches
  one, and reuses `Exception`'s behavior. Exceptions are the case Python's `except` matching
  is built for.

### Loggers are injected too

Both services pass the logger in: `*slog.Logger` in Go, structlog's `FilteringBoundLogger`
Protocol in Python. `*slog.Logger` is a concrete type, but its `slog.Handler` is the swap
point: tests construct `slog.New(slog.DiscardHandler)`.

## Consequences

- Every component in both services is unit tested with fakes and no change to the component,
  which is the principles' test. The fakes make time-dependent behavior (throttle edges,
  keepalives, backoff, replay pacing, staleness) deterministic, with no sleeps in unit tests.
- Record, replay, fan-out and the stats decorator were added without changing a consumer.
- Both composition roots are long: about 300 lines in Go and 275 in Python, much of it
  constructor calls. That is the cost of having no container, and the reason they are the only
  place that is.
- Constructors with many parameters (`DetectorService` takes 12) are a smell this approach
  makes visible. In Python they are keyword-only, so the wiring reads as a list of named
  dependencies.
- An interface per consumer means a concrete type can satisfy several near-identical
  interfaces. That is accepted: each one says exactly what its consumer uses.
