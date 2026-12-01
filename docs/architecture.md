# Architecture

This page shows how the pieces fit together. The decisions behind them, and the alternatives
considered, are in the ADRs:

| ADR | Decision |
|-----|----------|
| [ADR-001](adr/0001-protobuf-contracts.md) | Protobuf contracts managed with buf; the ingestor owns the books and publishes a throttled top-N `OrderBook`; decimals as strings |
| [ADR-002](adr/0002-persistence.md) | TimescaleDB tables for opportunities, spread samples and processing stats; buffered, batched writes |
| [ADR-003](adr/0003-record-and-replay.md) | Recording raw exchange frames and replaying them below the adapters; the generated demo |
| [ADR-004](adr/0004-opportunity-lifecycle.md) | Opportunities as lifecycles: open, new peaks, close, with a reason |
| [ADR-005](adr/0005-dependency-injection.md) | Manual constructor injection at one composition root per service |

## Overview

```mermaid
flowchart LR
    subgraph exchanges[Exchanges]
        direction TB
        kraken_ws[Kraken WS v2]
        coinbase_ws[Coinbase<br/>Advanced Trade WS]
    end

    subgraph ingestor[Go ingestor]
        direction TB
        dialer["Dialer<br/>ws · recording · replay"]
        reconnector["Reconnector<br/>backoff, idle timeout"]
        adapters["Kraken / Coinbase adapters<br/>local book, checksum or<br/>sequence check, resync"]
        pipeline["pipeline<br/>throttle + keepalive"]
        publisher[JetStream publisher]
        dialer --> reconnector --> adapters --> pipeline --> publisher
    end

    subgraph nats[NATS JetStream]
        direction TB
        books[("MD_BOOKS<br/>md.book.‹exchange›.‹symbol›")]
        trades[("MD_TRADES<br/>md.trade.‹exchange›.‹symbol›")]
    end

    subgraph detector[Python detector]
        direction TB
        feed["JetStreamFeed<br/>Protobuf → domain"]
        service[DetectorService]
        domain["domain<br/>BookStore · VWAP · fees<br/>tracker"]
        sinks["sinks<br/>log · opportunities<br/>samples · stats"]
        writer[BatchWriter]
        feed --> service --> domain --> sinks --> writer
    end

    subgraph storage[Storage and observability]
        direction TB
        db[(TimescaleDB)]
        prom["Prometheus<br/>scrapes both services"]
        loki[Loki]
        alloy["Alloy<br/>ships container logs"] --> loki
        grafana[Grafana] --> prom & loki & db
    end

    exchanges -- WebSocket --> ingestor
    ingestor -- Protobuf --> nats
    nats -- ordered consumers --> detector
    detector -- batched writes --> storage
```

Two services and one contract:
- The **Go ingestor** keeps a correct local order book per exchange and symbol, and publishes
  its top N levels (throttled) and every trade.
- The **Python detector** prices every ordered pair of exchanges at VWAP for a notional after
  taker fees, tracks opportunities as lifecycles, and stores them.
- They share only the Protobuf schema in `proto/`, from which both sides' code is generated
  (`make gen`), and NATS subjects (ADR-001).

There is no custom frontend: Grafana is the screen, over Prometheus, Loki and TimescaleDB.

## One book update, end to end

```mermaid
sequenceDiagram
    autonumber
    participant X as Exchange
    participant A as Adapter (Go)
    participant P as Pipeline (Go)
    participant N as JetStream
    participant S as DetectorService (Python)
    participant T as Detector + tracker
    participant W as BatchWriter
    participant D as TimescaleDB

    X->>A: book delta (WebSocket frame)
    A->>A: apply to the local book, verify checksum / sequence
    A->>P: BookUpdate (top N levels, exchange_ts, received_ts)
    P->>P: throttle: publish now, or hold until the 50 ms interval ends
    P->>N: OrderBook on md.book.kraken.BTC-USD (published_ts)
    N->>S: last message per subject (ordered consumer)
    S->>S: decode, drop if older than the stored book
    S->>T: scan BTC-USD: every ordered pair, VWAP after fees, staleness
    T-->>S: Opened / Updated / Closed events
    S->>W: rows (submit, never awaited)
    W->>D: batched upsert / COPY, every second
```

## The ingestor

| Package | Role |
|---------|------|
| `cmd/ingestor` | Composition root: config, wiring, the errgroup that runs the sources, the pipeline and the HTTP server |
| `internal/ws` | `Conn` and `Dialer` over WebSockets, the only user of the WebSocket library |
| `internal/exchange` | `MarketSource`, the sealed `Event` type, `Conn`/`Dialer`, `Reconnector` with exponential backoff and jitter, the idle-timeout `Conn`, `WithRecording` |
| `internal/exchange/kraken`, `coinbase` | The adapters: subscribe, parse the wire format, maintain the books, verify them, resync |
| `internal/exchange/replay` | The replay `Dialer` and `Conn`, the shared `Timeline`, `Rebase` (ADR-003) |
| `internal/recording` | NDJSON recordings of raw frames |
| `internal/book` | The local order book, stored worst first so updates near the top are cheap, and its top-N view |
| `internal/decimal` | Exact decimal text: parse, compare, no arithmetic |
| `internal/throttle` | Per-book publish throttle, leading and trailing edge, with keepalive |
| `internal/pipeline` | Events → throttle → `Publisher`, in one goroutine, so publishes stay in order |
| `internal/publish` | `Publisher` and its JetStream implementation; creates the streams |
| `internal/clock` | `Clock` and `Timer`, real and fake (`clocktest`) |
| `internal/metrics`, `httpserver`, `config` | Prometheus metrics, `/metrics` and `/healthz`, environment config |

Keeping a book correct is the adapters' job, and they fail loudly:
- **Kraken** sends a CRC32 checksum of its top 10 levels with every update. A mismatch resets
  the book and resubscribes.
- **Coinbase** numbers every message on a connection. A gap resets the book and reconnects, since
  Coinbase has no resubscribe for one channel.
- Either way the adapter emits a `BookReset`. The pipeline drops what it held for that book and
  stops its keepalive, so the detector sees the book go stale rather than trusting it.
- A connection silent for 10 s (both exchanges send a heartbeat every second) is closed and
  redialed, with backoff from 500 ms to 30 s.

## NATS JetStream

| Stream | Subjects | Storage | Retention | Why |
|--------|----------|---------|-----------|-----|
| `MD_BOOKS` | `md.book.<exchange>.<symbol>` | memory | 1 message per subject | Each `OrderBook` is the complete top of the book, so only the latest matters. A restarted detector gets every book at once. |
| `MD_TRADES` | `md.trade.<exchange>.<symbol>` | file | 10 minutes, deduplicated over 2 minutes by trade id | Trades are events, not state; deduplication makes a reconnect's replayed trades harmless. |

The detector reads both with ordered consumers that start from the last message per subject. It
resubscribes if no book arrives for 5 s, which covers a NATS restart that empties `MD_BOOKS`.

## The detector

| Module | Role |
|--------|------|
| `main.py` | Composition root: settings, logging, wiring, the task group, shutdown |
| `ports.py` | Protocols for the service's dependencies: `Clock`, `MarketFeed`, `OpportunitySink`, `ScanSink`, `Repository`, `Metrics` |
| `service.py` | `DetectorService`: market events → domain → sinks and metrics; the 1 s sweep |
| `domain/` | Pure logic, no IO: `BookStore`, `RecentTrades`, `vwap`, `FeeSchedule`, `Detector`, `OpportunityTracker` |
| `adapters/nats/` | Protobuf codec and the JetStream feed |
| `adapters/postgres/` | asyncpg repository: upserts and `COPY` |
| `adapters/` | Prometheus metrics, the structlog sink, the system clock |
| `persistence/` | Rows, `BatchWriter`, and the sinks that feed it: opportunities, per-second spread samples, 10 s processing stats |

Detection for one book:
1. Store it if it is newer, by `published_ts`, than the stored book of its exchange and symbol.
2. Scan its symbol: for every ordered pair (buy on A, sell on B) of exchanges quoting it:
   - **stale** if either book's `published_ts` is older than `MAX_STALENESS_MS`;
   - otherwise walk A's asks to buy `NOTIONAL` of quote currency, then B's bids to sell the
     quantity bought. **Insufficient liquidity** if the published levels run out;
   - otherwise a **spread**: gross from the two VWAPs, net after both taker fees, in bps.
3. Feed the scan to the tracker, which opens, updates or closes each pair's opportunity
   (ADR-004).
4. Send the events to the sinks and the scan to the spread sampler. Writes are queued, never
   awaited, so a slow or absent database never delays detection (ADR-002).

## Timestamps

Every message carries three:

| Field | Set by | Used for |
|-------|--------|----------|
| `exchange_ts` | the exchange, for the latest update in the book | `end_to_end_lag_seconds` (`now − exchange_ts`), for books with a new update and for trades |
| `received_ts` | the ingestor, when the frame arrived | telling a new update from a keepalive |
| `published_ts` | the ingestor, at each publish, keepalives included | staleness and ordering in the detector |

## Data

TimescaleDB, migrations in `deploy/migrations` (dbmate):

| Table | Kind | Content |
|-------|------|---------|
| `opportunities` | plain table | One row per lifecycle, keyed by pair and `opened_at`; upserted on each event |
| `spread_samples` | hypertable, 1-day chunks, compressed after 1 day, dropped after 30 | Every pair's outcome once a second: spread, stale or insufficient liquidity |
| `processing_stats` | hypertable, same policies | Books received, trades received and books out of order, per exchange and symbol, per 10 s |

Grafana reads them as a `grafana` role that can only `SELECT`.

## Failure handling

| Failure | What happens |
|---------|--------------|
| Checksum mismatch or sequence gap | The book resets and resyncs; downstream it goes stale, and its opportunities close as `stale` |
| Exchange connection lost or silent | Reconnect with backoff and jitter; the books resync from a fresh snapshot |
| NATS down | The ingestor's publishes fail and are counted; the detector's client reconnects and its feed resubscribes |
| Every feed stops | The detector's 1 s sweep still scans, so open opportunities close as `stale` |
| Database down or slow | Rows stay buffered (up to 100,000 per table, then the oldest are dropped and counted) and are retried with backoff; detection carries on |
| Detector restart | Open opportunities are written at shutdown; the next start closes them as `detector_stopped` |

Prometheus alert rules cover each of these (README, Observability).

## Testing

| Layer | How |
|-------|-----|
| Components | Unit tests with injected fakes (`clocktest`, `exchangetest`, `tests/fakes.py`), no network, no sleeps (ADR-005) |
| Adapters | Recorded exchange messages in `testdata/`, replayed through scripted `Conn`s |
| Domain | Example tests plus hypothesis property tests: no opportunity between identical books, net spread falls as fees rise, VWAP lies between the best and worst prices walked |
| Contract | Golden Protobuf files written by Go and read by Python (`fixtures/contracts`), `buf breaking`, and a codegen drift check |
| Database | Integration tests against TimescaleDB in Docker (testcontainers): migrations up and down, upserts, `COPY` |
| Deployment | `promtool` unit tests for every alert rule; Prometheus, Alloy and dashboard checks (`make lint-deploy`) |
| Whole pipeline | `make e2e`: the demo recording through ingestor, NATS, detector and TimescaleDB, checked against `fixtures/recordings/demo.expected` (ADR-003) |
| Performance | `make bench`: micro-benchmarks of the hot paths; `make pipeline-stats`: latency quantiles of a running stack |
