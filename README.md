# arbitrage-scanner

[![CI](https://github.com/crestanigabriel/arbitrage-scanner/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/crestanigabriel/arbitrage-scanner/actions/workflows/ci.yml)
![Go](https://img.shields.io/github/go-mod/go-version/crestanigabriel/arbitrage-scanner?filename=services%2Fingestor%2Fgo.mod)
![Python](https://img.shields.io/badge/python-3.13-3776AB?logo=python&logoColor=white)
![Protobuf](https://img.shields.io/badge/contracts-protobuf%20%2B%20buf-4285F4)

Real-time cross-exchange crypto arbitrage scanner. A **Go ingestor** keeps the public order books
of Kraken and Coinbase in sync and publishes them, with every trade, to **NATS JetStream** as
Protobuf. A **Python detector** prices buying on one exchange and selling on the other at the
depth a real order would take, after taker fees. It tracks each opportunity from open to close,
stores it in **TimescaleDB**, and **Grafana** shows the market, the opportunities and the health
of the pipeline.

It is a portfolio project: the point is the engineering, not the profit. Arbitrage between
Kraken and Coinbase above their fees is rare, so the repo also ships a deterministic recording
in which three opportunities open and close every 48 seconds with the real fees.

![One pass of the demo recording on the Market dashboard: the net spread of each direction
crosses zero, and the latest values flip between the pairs](docs/images/demo.gif)

## Highlights

- **Correct order books, maintained in one place.** Kraken's CRC32 checksum and Coinbase's
  sequence numbers are checked on every update. A failure resyncs the book, and downstream the
  book goes stale rather than being trusted. Books are published as a throttled top-N snapshot
  (50 ms, up to 100 levels) with a keepalive.
- **One schema, two languages.** Protobuf contracts managed with buf: lint, breaking-change
  checks against `main`, codegen drift checks, and golden files written by Go and read by
  Python.
- **Prices you could trade at.** Each leg walks the book for a notional (VWAP), both taker fees
  are charged, and a book without enough depth or older than 3 s is reported as such, never
  guessed around.
- **Opportunities as lifecycles,** open → new peaks → close with a reason, not one row per
  tick.
- **Record and replay below the adapters.** A replay runs the same checksums, resyncs and
  reconnects as a live feed. CI replays the demo through the whole stack and checks every
  opportunity stored, to the basis point.
- **Built to be tested.** Constructor injection behind small interfaces in both services, so
  every component is unit tested with fakes: no network, no sleeps, no patching.
- **Observable.** Prometheus metrics and alert rules (with `promtool` tests), logs in Loki, and
  three provisioned Grafana dashboards.

## Architecture

```mermaid
flowchart LR
    kraken[Kraken WS] & coinbase[Coinbase WS] --> ingestor["Go ingestor<br/>books, checksums,<br/>throttle"]
    ingestor -- Protobuf --> nats[(NATS<br/>JetStream)]
    nats --> detector["Python detector<br/>VWAP, fees,<br/>lifecycles"]
    detector --> db[(TimescaleDB)]
    db & prom[Prometheus] & loki[Loki] --> grafana[Grafana]
```

[docs/architecture.md](docs/architecture.md) has the full picture: the components, one book
update end to end, both services' packages, the streams, the timestamps, the tables, failure
handling and testing.

## Quickstart

You need [Docker](https://docs.docker.com/get-docker/) with Compose v2+ and GNU Make.

```sh
make up-replay   # the whole stack on the demo recording, with the real fees
```

Open Grafana at <http://localhost:3000> (no login) and go to **Opportunities** or **Market**:
the first opportunities appear within a minute. `make up` runs the same stack on the live
exchanges, with no API keys, and `make down` stops it.

To develop, you also need [Go](https://go.dev/dl/) 1.27+ and [uv](https://docs.astral.sh/uv/),
which installs Python 3.13 and the Python tooling. `golangci-lint`, `buf` and `protoc` are
downloaded into `./bin` at pinned versions the first time a target needs them (or all at once
with `make tools`). `protoc-gen-go` is a `go tool` of the ingestor module. The 3.81 Make that
ships with macOS is fine.

```sh
make lint test          # all linters and unit tests, as CI runs them
make test-integration   # the detector against TimescaleDB in Docker
make e2e                # the demo through the whole pipeline, checked
make help               # every target
```

## Screenshots

**Opportunities:** counts, durations, best peak, close reasons and the latest lifecycles.

![Opportunities dashboard](docs/images/opportunities.png)

**Market:** the net and gross spread of each direction, the VWAP of each side for the notional,
and the outcome of every sample.

![Market dashboard](docs/images/market.png)

<details>
<summary><b>Pipeline health:</b> service status, alerts, throughput, resyncs, latencies, database writes and logs</summary>

![Pipeline health dashboard](docs/images/pipeline-health.png)

</details>

`make screenshots` regenerates these images from the demo recording.

## Design decisions

| Decision | Why | Record |
|----------|-----|--------|
| The ingestor owns the books and publishes a throttled top-N snapshot, not deltas | Book maintenance is subtle and exchange-specific; doing it once in Go keeps the detector simple and stateless per message | [ADR-001](docs/adr/0001-protobuf-contracts.md) |
| Protobuf with buf, decimals as strings | One schema for Go and Python with breaking-change checks; no float ever touches a price | [ADR-001](docs/adr/0001-protobuf-contracts.md) |
| JetStream: books in memory with the last message per subject, trades on file with deduplication | A restarted detector has every book at once; a reconnect can't store a trade twice | [ADR-001](docs/adr/0001-protobuf-contracts.md), [architecture](docs/architecture.md#nats-jetstream) |
| Opportunities are lifecycles keyed by pair and opening time, with no hysteresis | Durations and peaks are what matter to someone acting on them; flapping stays visible | [ADR-004](docs/adr/0004-opportunity-lifecycle.md) |
| Staleness by publish time, renewed by a keepalive | A quiet book stays usable; a lost or resynced one goes stale in 3 s | [ADR-004](docs/adr/0004-opportunity-lifecycle.md) |
| Upserted lifecycles, sampled spreads and rolled-up stats in TimescaleDB, written by a batch writer that detection never waits for | The dashboards need SQL; the database being down must not stop detection | [ADR-002](docs/adr/0002-persistence.md) |
| Record raw frames and replay them below the adapters | The replay exercises the real parsing, checksums and resyncs, and the demo is reproducible | [ADR-003](docs/adr/0003-record-and-replay.md) |
| Manual constructor injection, one composition root per service | Every dependency can be faked in tests, and the same seams carry record, replay and fan-out | [ADR-005](docs/adr/0005-dependency-injection.md), [principles](docs/ARCHITECTURE_PRINCIPLES.md) |

## Performance

Measured on an Intel Core i7-13620H laptop, under WSL2 (Linux 6.6), Go 1.27 and Python 3.13,
on 2026-12-01.

**The live pipeline** (`make up`, BTC-USD, `make pipeline-stats` over 10 minutes):

| Measure | p50 | p99 |
|---|--:|--:|
| JetStream publish to ack, book | 0.8 ms | 3.0 ms |
| JetStream publish to ack, trade | 0.6 ms | 2.2 ms |
| Detection per book: store, scan both directions, track | 334 µs | 1.1 ms |

| Throughput | Per second |
|---|--:|
| Book updates received: Kraken / Coinbase | 300 / 19 |
| Books published after the 50 ms throttle: Kraken / Coinbase | 18.4 / 18.0 |
| Trades: Kraken / Coinbase | 3.1 / 21.4 |

The throttle turns Kraken's 300 updates a second into 18 publishes, about 6%. The detector
receives about 36 books a second from both exchanges and spends about 12 ms of each second on
them, decoding aside.

The end-to-end lag (`now − exchange_ts`) is not reported: it needs a clock in sync with the
exchanges', and this machine's was 0.24 s behind them. `make pipeline-stats` warns when that
happens.

**Micro-benchmarks** (`make bench`):

| Hot path | Time | Allocations |
|---|--:|--:|
| Kraken checksum (CRC32 of the top 10 levels a side), on every Kraken update | 1.8 µs | 3 |
| `decimal.Parse` of a price / a quantity, twice per level | 24 / 32 ns | 0 |
| `decimal.Cmp` of two prices | 10.5 ns | 0 |
| Book: replace a quantity / remove and re-insert a level near the top, Coinbase-sized book | 209 / 459 ns | 0 |
| Throttle: `Offer` held / published at once | 42 / 77 ns | 0 |
| Python: decode a 50-level `OrderBook` from Protobuf | 261 µs | |
| Python: VWAP walk for 10,000 USD (9 levels) | 8.2 µs | |
| Python: scan both directions and update the tracker | 57 µs | |

Decoding dominates the detector's time per book, at about 4.5 times the scan it feeds: each of
the 100 levels is checked against the contract's decimal pattern and parsed into a `Decimal`.

**Why the book stores the best price last.** A book the size of Coinbase's BTC-USD (12k bids,
25k asks) is a sorted slice per side. Inserts and removals land near the best price: in a live
capture, half were within 60 levels of it and 90% within 146. Storing each side worst first
puts them at the end of the slice, where they move almost nothing. Apple M5 Pro, before and
after that change (`go test -bench . ./internal/book`):

| Benchmark                       | Best first | Worst first |
|---------------------------------|-----------:|------------:|
| remove + insert at the top      | 60.2 µs    | 155 ns      |
| remove + insert 5 levels down   | 60.1 µs    | 180 ns      |
| remove + insert at the bottom   | 167 ns     | 62.2 µs     |
| replace a quantity (any depth)  | 70–87 ns   | 75–87 ns    |
| load a whole snapshot           | 7.3 ms     | 7.0 ms (`Load`, sorted once) |
| `Top(100)`                      | 1.8 µs     | 2.4 µs      |

## What I'd do next

- **Hysteresis.** A second, lower close threshold, defaulting to the open one, so a spread
  hovering at the threshold doesn't make many short opportunities (ADR-004).
- **Real fees and costs.** Volume-tiered and maker fees, withdrawal and transfer costs, and the
  inventory each side needs: a spread is only an opportunity if both legs can be funded.
- **A third exchange** (Binance or Bitstamp), to show that an adapter is all it takes.
- **Triangular arbitrage** within one exchange, on the same books.
- **More symbols,** and a detector that scans them in parallel.
- **Tracing** with OpenTelemetry across Go → NATS headers → Python, next to the lag metric.
- **A faster decode.** Decoding a 50-level book in Python costs about 4.5 times the scan it
  feeds (see [Performance](#performance)); parsing only the levels the VWAP walk reaches would
  cut most of it.
- **An end-to-end lag that survives clock skew.** It is measured against the exchanges' clocks,
  and the histogram can't show a negative lag. Measuring from the ingestor's `received_ts`
  splits the network from the pipeline, and needs no clock agreement with the exchanges.
- **Shared memory instead of NATS** for books when both services share a host, with an
  unthrottled feed (ADR-001's possible improvement).
- **Kubernetes manifests** or a Helm chart.

## Using the stack

The ingestor streams the public feeds of Kraken and Coinbase (no API keys). It publishes the
top of each book to `md.book.<exchange>.<symbol>` and every trade to
`md.trade.<exchange>.<symbol>`, as Protobuf. Once it is up:

```sh
curl localhost:8080/healthz    # "ok" while connected to NATS, 503 otherwise
curl localhost:8080/metrics    # Prometheus metrics, listed below
```

The detector reads those subjects and logs each opportunity's lifecycle as JSON
(`opportunity_opened`, `opportunity_updated`, `opportunity_closed`):

```sh
docker compose -f deploy/docker-compose.yml logs -f detector
curl localhost:8081/metrics    # detector metrics, listed below
```

With real taker fees (40 bps on Kraken, 60 on Coinbase, at the lowest volume tier), a spread
between them that pays is rare. `make up-replay` shows the lifecycle at work with those fees: the
ingestor replays a crafted recording in which three opportunities open and close every 48 s (see
[Record and replay](#record-and-replay)). On the live feeds, overriding the fees and the threshold
does it too:

```sh
TAKER_FEE_BPS=kraken:0,coinbase:0 THRESHOLD_BPS=-5 make up
```

The detector also stores everything in TimescaleDB (see [ADR-002](docs/adr/0002-persistence.md)):
`opportunities` (one row per lifecycle, updated as it peaks and closes), `spread_samples` (every
pair, once a second) and `processing_stats` (books and trades per 10 s). `make psql` opens a
shell on it:

```sql
SELECT buy_exchange, sell_exchange, opened_at, closed_at - opened_at AS duration,
       close_reason, peak_net_bps, quantity
FROM opportunities ORDER BY opened_at DESC LIMIT 10;

SELECT time_bucket('1 minute', time) AS minute, buy_exchange, sell_exchange,
       avg(net_bps) AS avg_net_bps, max(net_bps) AS max_net_bps
FROM spread_samples WHERE time > now() - interval '15 minutes'
GROUP BY 1, 2, 3 ORDER BY 1 DESC;
```

To run a service from source instead, start only its dependencies: NATS, and TimescaleDB with
its migrations applied. A container and a local run of the same service share a port (8080 for
the ingestor, 8081 for the detector), so they can't run at the same time.

```sh
make up-deps
make run-ingestor   # Ctrl-C stops it cleanly
make run-detector   # in another terminal
```

## Configuration and metrics

### Ingestor configuration

All configuration comes from environment variables and is validated at startup. Every
variable is optional and falls back to its default.

`make run-ingestor` loads them from [`deploy/ingestor.env`](deploy/ingestor.env). That file
lists every variable with its default, and you can edit it. Variables already set in your
shell win over the file, and `INGESTOR_ENV` selects a different file:

```sh
BOOK_DEPTH=100 BOOK_THROTTLE_MS=0 make run-ingestor   # one-off override
make run-ingestor INGESTOR_ENV=my.env                 # another file
```

A test checks that `deploy/ingestor.env` loads and lists exactly the variables below, so a
misspelt name can't be ignored silently.

| Variable           | Default                  | Meaning                                                        |
|--------------------|--------------------------|----------------------------------------------------------------|
| `SYMBOLS`          | `BTC-USD`                | Comma-separated canonical symbols, e.g. `BTC-USD,ETH-USD`      |
| `BOOK_DEPTH`       | `50`                     | Levels per side in each published book, 1–100                  |
| `BOOK_THROTTLE_MS` | `50`                     | Minimum interval between publishes of one book; 0 publishes every update |
| `BOOK_KEEPALIVE_MS`| `1000`                   | Publish an unchanged book again after this long; 0 or ≥ `BOOK_THROTTLE_MS`, 0 turns it off |
| `NATS_URL`         | `nats://localhost:4222`  | NATS server                                                    |
| `KRAKEN_WS_URL`    | `wss://ws.kraken.com/v2` | Kraken WebSocket API v2 endpoint                               |
| `COINBASE_WS_URL`  | `wss://advanced-trade-ws.coinbase.com` | Coinbase Advanced Trade WebSocket endpoint       |
| `HTTP_ADDR`        | `:8080`                  | Listen address of `/metrics` and `/healthz`                    |
| `LOG_LEVEL`        | `info`                   | `debug`, `info`, `warn` or `error`; logs are JSON on stderr     |
| `RECORD_FILE`      | (none)                   | Record every frame received to this NDJSON file, gzipped if it ends in `.gz` |
| `REPLAY_FILE`      | (none)                   | Replay this recording instead of connecting to the exchanges   |
| `REPLAY_SPEED`     | `1`                      | How much faster than recorded a replay runs, e.g. `2` or `0.5` |

Every symbol is streamed from both exchanges. On Coinbase, `BTC-USD` is the unified USD/USDC
book: `-USDC` symbols are aliases of it and are rejected at startup, except USDT-USDC and
EURC-USDC. The compose service reads the same file and only points `NATS_URL` at the `nats`
container.

### Ingestor metrics

`GET /metrics` on `HTTP_ADDR` serves these, plus the standard Go and process metrics:

| Metric                                      | Type      | Meaning                                                    |
|---------------------------------------------|-----------|------------------------------------------------------------|
| `updates_total{exchange,symbol}`            | counter   | In-sync book updates received, before the throttle          |
| `books_published_total{exchange,symbol}`    | counter   | OrderBooks published, keepalives included; the ratio to `updates_total` is what the throttle saves |
| `trades_total{exchange,symbol}`             | counter   | Trades received                                            |
| `resyncs_total{exchange,symbol,reason}`     | counter   | Books taken out of sync: `checksum` (Kraken), `sequence` (Coinbase), `protocol`, `reconnect` |
| `reconnects_total{exchange}`                | counter   | Connections lost or dials failed                           |
| `book_levels{exchange,symbol,side}`         | gauge     | Levels in the local book: about 37k for Coinbase BTC-USD, at most 100 for Kraken |
| `publish_duration_seconds{kind}`            | histogram | Publish to JetStream ack, `book` or `trade`                |
| `publish_errors_total{kind}`                | counter   | Failed publishes, `book` or `trade`                        |

`GET /healthz` answers 200 while the NATS connection is up and 503 otherwise. The image has no
shell or curl, so its healthcheck is the binary itself: `/ingestor healthcheck`.

### Detector configuration

Like the ingestor, the detector reads environment variables and validates them at startup.
`make run-detector` loads [`deploy/detector.env`](deploy/detector.env); variables set in your
shell win, and `DETECTOR_ENV` selects another file. Compose reads the same file, and shell values
of `TAKER_FEE_BPS`, `THRESHOLD_BPS` and `NOTIONAL` override it there too; compose points
`NATS_URL` and `DATABASE_URL` at its containers. A test checks that the file lists exactly these
variables, and that compose's fallbacks match it.

| Variable           | Default                 | Meaning                                                         |
|--------------------|-------------------------|-----------------------------------------------------------------|
| `NATS_URL`         | `nats://localhost:4222` | NATS server                                                     |
| `DATABASE_URL`     | `postgres://arbscanner:arbscanner@localhost:5432/arbscanner?sslmode=disable` | TimescaleDB (`make up-deps` serves it). Detection carries on while it is down; rows are buffered |
| `NOTIONAL`         | `10000`                 | Quote currency spent on the buy leg of every pair, walked through the book depth |
| `THRESHOLD_BPS`    | `0`                     | Net spread after both taker fees from which a pair is an opportunity; may be negative |
| `TAKER_FEE_BPS`    | none: required          | Taker fee per exchange, e.g. `kraken:40,coinbase:60`. It also lists the exchanges used; others are dropped |
| `MAX_STALENESS_MS` | `3000`                  | Oldest book still used, by its `published_ts` (three ingestor keepalives) |
| `METRICS_PORT`     | `8081`                  | Port of `/metrics`                                              |
| `LOG_LEVEL`        | `info`                  | `debug`, `info`, `warn` or `error`; logs are JSON on stderr      |

### Detector metrics

`GET /metrics` on `METRICS_PORT` serves these, plus the standard Python process metrics:

| Metric                                                    | Type      | Meaning                                                    |
|-----------------------------------------------------------|-----------|------------------------------------------------------------|
| `books_received_total{exchange,symbol}`                   | counter   | Order books received                                       |
| `books_out_of_order_total{exchange,symbol}`               | counter   | Books ignored because they were published before the stored one |
| `trades_received_total{exchange,symbol}`                  | counter   | Trades received                                            |
| `messages_dropped_total{kind,reason}`                     | counter   | Messages not used: `invalid`, or `unknown_exchange` (no taker fee) |
| `end_to_end_lag_seconds{kind,exchange}`                   | histogram | `now - exchange_ts` for books with a new update and for trades, delivered live |
| `detection_duration_seconds`                              | histogram | Time to store one book, scan its symbol and update the opportunities |
| `opportunities_opened_total{symbol,buy_exchange,sell_exchange}` | counter | Opportunities opened                                   |
| `db_rows_written_total{table}`                            | counter   | Rows written to TimescaleDB                                |
| `db_rows_dropped_total{table}`                            | counter   | Rows dropped unwritten because the table's write buffer (100,000 rows) was full |
| `db_write_errors_total{table}`                            | counter   | Failed batch writes; their rows are kept and retried       |
| `db_write_duration_seconds{table}`                        | histogram | Time to write one batch                                    |

The image's healthcheck is `detector healthcheck`, which fetches `/metrics`.

## Record and replay

The ingestor can record what the exchanges send and replay it later
(see [ADR-003](docs/adr/0003-record-and-replay.md)):

```sh
make up-deps
make record                    # live, recording to fixtures/recordings/live-<UTC time>.ndjson.gz until Ctrl-C
REPLAY=live-20261201T120000Z.ndjson.gz make up-replay   # the whole stack on it
```

A recording is NDJSON: one line per frame received, exactly as the exchange sent it, and a line
where each connection starts. BTC-USD on both exchanges makes about 1 MB a minute gzipped; live
recordings are gitignored.

Replay happens below the exchange adapters: a replay `Dialer` serves each recorded connection,
and the real Kraken and Coinbase adapters read it. So a replay runs the same checksums, sequence
checks, resyncs and reconnects as a live feed, at the recorded pace (`REPLAY_SPEED` changes it),
with both exchanges kept in step. It loops, 2 s after the end of each pass. Exchange timestamps
are moved to the present, so the end-to-end lag is the recorded one, and trade ids get the pass
number, so that JetStream doesn't drop the next pass's trades as duplicates.

### The demo recording

`make up-replay` replays `fixtures/recordings/demo.ndjson` by default. It is generated, not
captured: a Go test (`make demo-fixture`) writes a 45 s BTC-USD pass for the real fees, and
replays it through the adapters to check every book. Each pass:

| Time | What happens | Opportunity |
|------|--------------|-------------|
| 8–14 s  | Kraken trades up to 1600 USD above Coinbase, then comes back | buy Coinbase, sell Kraken: peak 58.11 bps net, closes `below_threshold` |
| 18–21 s | Coinbase trades up to 1700 USD above Kraken, then Kraken's asks thin out to 6000 USD | buy Kraken, sell Coinbase: peak 67.81 bps, closes `insufficient_liquidity` |
| 28–37 s | Kraken trades 1500 USD up, then Coinbase skips a sequence number: the ingestor resets its book and reconnects | buy Coinbase, sell Kraken: peak 48.21 bps, closes `stale` |

Every pass ends with a reconnect of both exchanges, and has the Coinbase gap, so
`BookResyncsFrequent` fires in replay mode: Coinbase's after about 3 passes, Kraken's after 6.
That is the recording's doing.

`make e2e` checks the whole pipeline on it. It starts NATS, TimescaleDB, the ingestor and the
detector on the demo recording as a compose project of its own, with no published ports, so it
runs beside a dev stack. It waits until the `opportunities` table holds each opportunity listed in
`fixtures/recordings/demo.expected`, closed for its reason with its exact peak (about 25 s), and
then removes the project and its volumes. CI runs it.

## Observability

`make up` also starts the observability stack, all configured in `deploy/`:

| Service    | URL                       | What it does                                                    |
|------------|---------------------------|-----------------------------------------------------------------|
| Grafana    | <http://localhost:3000>   | Dashboards, provisioned from `deploy/grafana`                   |
| Prometheus | <http://localhost:9090>   | Scrapes both services every 5 s; `/alerts` lists the alert rules |
| Loki       | <http://localhost:3100>   | Stores the containers' logs for 7 days                          |
| Alloy      | <http://localhost:12345>  | Ships every container's log to Loki, through the Docker socket  |

Grafana opens on **Pipeline health**. All three dashboards are in the *Arbitrage scanner* folder,
linked to each other at the top:

- **Pipeline health** (Prometheus and Loki):
  - service status, firing alerts and end-to-end lag
  - the ingestor's updates against publishes (what the throttle saves), trades, local book
    levels, resyncs by reason, reconnects and JetStream publish latency
  - the detector's books and trades received, drops, detection time and lag per exchange
  - database writes, errors and dropped rows
  - log rate and the logs of both services, filtered by `level`
- **Market** (TimescaleDB): the latest net and gross spread per pair, both over time, the VWAP of
  each exchange's bids and asks for the notional, and the sample outcomes (`spread`, `stale`,
  `insufficient_liquidity`).
- **Opportunities** (TimescaleDB): opened and open counts, median duration, best peak, opened per
  pair, close reasons, the duration distribution, recent opportunities and their lifecycle log
  lines.

Grafana reads TimescaleDB as the `grafana` role, which can only `SELECT` the three tables (see
`deploy/migrations/*_grafana_reader.sql`). The dashboards are JSON in `deploy/grafana/dashboards`
and can't be saved from the UI: change the files. Grafana reloads them within 10 s.

Prometheus evaluates the alert rules in `deploy/prometheus/rules`. There is no Alertmanager: firing
alerts show on its `/alerts` page and in Pipeline health.

| Alert                   | Fires when                                                              |
|-------------------------|-------------------------------------------------------------------------|
| `ServiceDown`           | the ingestor or the detector can't be scraped for 1 minute               |
| `BookFeedStale`         | the ingestor publishes no book of an exchange and symbol for 2 minutes, keepalives included |
| `DetectorNoLiveBooks`   | no live book with a new update reaches the detector from an exchange for 2 minutes |
| `BookResyncsFrequent`   | a book goes out of sync more than 5 times in 15 minutes                  |
| `PublishErrors`         | JetStream publishes keep failing for a minute                            |
| `DatabaseWriteFailing`  | writes to a table keep failing for a minute (the rows stay buffered)    |
| `DatabaseRowsDropped`   | a table's write buffer is full and rows are lost                         |

`make lint-deploy` checks the Prometheus config, runs the `promtool` unit tests of every rule
(`deploy/prometheus/tests`), validates and format-checks the Alloy config, and checks that each
dashboard uses only the provisioned datasources. It runs the tools from the images compose pins,
so it needs Docker but nothing installed. CI runs it too.

Prometheus scrapes the containers by their compose names, so a service run with `make run-*`
isn't scraped, and Alloy only ships container logs.

## Make targets

| Target          | What it does                                                        |
|-----------------|---------------------------------------------------------------------|
| `help`          | List the targets (the default goal)                                 |
| `lint`          | `lint-go` (golangci-lint), `lint-py` (ruff, ty), `lint-proto` (buf) |
| `test`          | `test-go` (`go test -race`) + `test-py` (pytest, unit tests)        |
| `test-integration` | Detector integration tests against TimescaleDB in Docker (testcontainers) |
| `bench`         | Go and Python micro-benchmarks (see [Performance](#performance))    |
| `lint-deploy`   | Check Prometheus config, alert rule tests, Alloy config and dashboards (in Docker) |
| `fmt`           | Auto-format Go, Python and protobuf code                            |
| `up`            | `docker compose up -d --wait --build` for `deploy/docker-compose.yml` |
| `up-replay`     | The same on a recording (`REPLAY`, default the demo; `REPLAY_SPEED`) |
| `e2e`           | Replay the demo through the pipeline and check the opportunities stored |
| `pipeline-stats` | Latency and throughput quantiles of the running stack, from Prometheus (`WINDOW`) |
| `screenshots`   | Regenerate `docs/images` from the stack on the demo recording (in Docker) |
| `up-deps`       | Start NATS and TimescaleDB and apply migrations, for `make run-*`   |
| `down`          | Stop the local stack (volumes are kept)                             |
| `migrate`       | Apply pending migrations from `deploy/migrations` with dbmate        |
| `psql`          | Open `psql` on the local TimescaleDB                                |
| `run-ingestor`  | Run the ingestor locally with `deploy/ingestor.env` (needs `make up-deps`) |
| `run-detector`  | Run the detector locally with `deploy/detector.env` (needs `make up-deps` and the ingestor) |
| `record`        | Run the ingestor live and record the exchanges' frames to `RECORDING` (needs `make up-deps`) |
| `demo-fixture`  | Regenerate the demo recording from its scenario                     |
| `gen`           | Regenerate Go and Python code from `proto/` (commit the result)     |
| `breaking`      | `buf breaking` against `BREAKING_REF` (default `main`)              |
| `tools`         | Install pinned tool binaries into `./bin`                           |
| `hooks`         | Enable the git hooks in `.githooks` (commit message check)          |
| `check-commits` | Check commit messages in `RANGE` (default `origin/main..HEAD`)      |

## Repository layout

```
proto/               Protobuf contracts shared by both services (see ADR-001)
services/ingestor/   Go module: exchange adapters → maintained books + trades → NATS
services/detector/   Python (uv): consumes books and trades, detects and tracks opportunities
fixtures/            test data shared across services: Protobuf golden files, the demo recording and its expected opportunities
deploy/              docker-compose (NATS, TimescaleDB, ingestor, detector, observability) and its replay and e2e overrides,
                     env files, SQL migrations (dbmate), Prometheus config and alert rules, Loki, Alloy, Grafana provisioning
                     and dashboards
docs/                architecture overview, ADRs, architecture principles, roadmap, README images
scripts/             repo tooling (commit message check, env file loader for `make run-*`, the e2e check,
                     pipeline stats, screenshots)
.githooks/           git hooks, enabled with `make hooks`
```

## Commits

Commit subjects follow [Conventional Commits](https://www.conventionalcommits.org):
`<type>(<scope>): <description>`, for example `feat(ingestor): add Kraken order book adapter`.
Allowed types are `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`
and `revert`. CI rejects non-conforming commits, and `make hooks` turns on the same check locally.

## Design rules

The code follows the binding [architecture principles](docs/ARCHITECTURE_PRINCIPLES.md):
composition over inheritance, depending on interfaces, and constructor injection wired in a single
composition root per service.
