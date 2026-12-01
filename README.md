# arbitrage-scanner

Real-time cross-exchange crypto arbitrage scanner. A **Go ingestor** maintains the public order
books of Kraken and Coinbase and publishes the top of each book (up to 100 levels, throttled) and
every trade to **NATS JetStream** as Protobuf. A **Python detector** finds arbitrage after fees
and depth, and **Grafana** shows the pipeline and the opportunities.

> **Status:** M8: the whole pipeline runs live or on a recording. The Go ingestor streams Kraken
> and Coinbase books and trades to JetStream, and can record them and replay them through the
> same adapters. The Python detector reads them, prices each pair at VWAP after taker fees, and
> stores opportunity lifecycles, per-second spread samples and processing stats in TimescaleDB.
> Prometheus, Loki and Grafana show the metrics, logs and data, with alert rules on top. A crafted
> recording makes the demo deterministic, and a CI job checks its opportunities end to end. Next
> is M9, portfolio polish. See the [roadmap](docs/ROADMAP.md).

## Prerequisites

- [Go](https://go.dev/dl/) 1.27+
- [uv](https://docs.astral.sh/uv/). It installs Python 3.13 and the Python tooling for you.
- [Docker](https://docs.docker.com/get-docker/) with Compose v2+
- GNU Make (the 3.81 that ships with macOS is fine)

`golangci-lint`, `buf` and `protoc` are downloaded automatically into `./bin` at pinned versions
the first time a target needs them (or all at once with `make tools`). `protoc-gen-go` is a
`go tool` of the ingestor module, so it needs no install.

## Quickstart

```sh
make lint test   # all linters and unit tests, as CI runs them
make test-integration   # against TimescaleDB in Docker, also in CI
make up          # build and start the local stack: NATS with JetStream, TimescaleDB, the ingestor, the detector,
                 # Prometheus, Loki, Alloy and Grafana
make up-replay   # the same stack on the demo recording instead of the live exchanges
make down        # stop it
```

Then open Grafana at <http://localhost:3000>. The dashboards need no login; `admin` / `admin`
edits them. See [Observability](#observability).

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

### Book benchmarks

`go test -bench . ./internal/book` (in `services/ingestor`) runs the benchmarks on a book the
size of Coinbase's BTC-USD (12k bids, 25k asks). Each side is stored worst first, so the
best price is at the end of its slice. Inserts and removals land near the best price: in a
live capture, half were within 60 levels of it and 90% within 146. At the end of the slice
they move almost nothing. Apple M5 Pro, before and after that change:

| Benchmark                       | Best first | Worst first |
|---------------------------------|-----------:|------------:|
| remove + insert at the top      | 60.2 µs    | 155 ns      |
| remove + insert 5 levels down   | 60.1 µs    | 180 ns      |
| remove + insert at the bottom   | 167 ns     | 62.2 µs     |
| replace a quantity (any depth)  | 70–87 ns   | 75–87 ns    |
| load a whole snapshot           | 7.3 ms     | 7.0 ms (`Load`, sorted once) |
| `Top(100)`                      | 1.8 µs     | 2.4 µs      |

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
| `lint-deploy`   | Check Prometheus config, alert rule tests, Alloy config and dashboards (in Docker) |
| `fmt`           | Auto-format Go, Python and protobuf code                            |
| `up`            | `docker compose up -d --wait --build` for `deploy/docker-compose.yml` |
| `up-replay`     | The same on a recording (`REPLAY`, default the demo; `REPLAY_SPEED`) |
| `e2e`           | Replay the demo through the pipeline and check the opportunities stored |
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
docs/                roadmap, architecture principles, ADRs
scripts/             repo tooling (commit message check, env file loader for `make run-*`, the e2e check)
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
