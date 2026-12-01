# Roadmap

## Context
Portfolio project to show Go and Python skills: a **Go ingestor** streams the public order books
and trades of Kraken and Coinbase (unauthenticated), maintains the books, and publishes the top of
each book (configurable depth up to 100 levels, throttled) and every trade on **NATS JetStream**
as **Protobuf**. A **Python detector** reads them and finds cross-exchange arbitrage after fees
and depth. It stores opportunities and processing stats in **PostgreSQL + TimescaleDB**.
**Prometheus + Loki + Grafana** show metrics, logs and data. There is no custom frontend: Grafana
is the screen.

The rules in `docs/ARCHITECTURE_PRINCIPLES.md` are binding:
- composition over inheritance
- depend on interfaces
- constructor injection, with all wiring in a single composition root per service (`cmd/ingestor/main.go`, `detector/main.py`)

Every external thing goes behind an interface so tests can use fakes: WebSocket conns, NATS, DB,
clock, logger, config.

What makes this stand out from a toy project:
- correct order-book maintenance in one place (Kraken checksum, Coinbase sequence numbers, resync), published as a throttled top-N book
- one Protobuf schema for Go and Python, with breaking-change checks and a cross-language golden test
- VWAP depth walking with fees
- stale-quote rejection
- tracking opportunities as *lifecycles* (open → peak → close), not one row per tick
- a deterministic record/replay mode, because real arbitrage above fees between Kraken and Coinbase is rare and the demo needs to show something

Working mode: one milestone at a time, each reviewed before the next starts.

## Monorepo layout (target)
```
proto/arbscanner/marketdata/v1/*.proto   buf.yaml, buf.gen.yaml at the root (Go + Python codegen)
services/ingestor/                 Go module
  cmd/ingestor/main.go             composition root
  internal/gen/                    generated Protobuf code (`make gen`)
  internal/contract/               cross-language golden tests for the contracts
  internal/exchange/               MarketSource, Event, Conn/Dialer, Reconnector + Backoff, idle-timeout Conn
  internal/exchange/{kraken,coinbase}/   adapters implementing MarketSource
  internal/exchange/replay/        replay transport (Dialer/Conn) under the adapters, Timeline, Rebase
  internal/recording/              NDJSON recordings of raw exchange frames
  internal/exchange/exchangetest/  scripted Conn and Dialer fakes for adapter tests
  internal/book/                   local order book, top-N view
  internal/decimal/                exact decimal text (parse, compare; no arithmetic)
  internal/throttle/               per-book publish throttle (leading + trailing edge)
  internal/pipeline/               events → throttle → Publisher
  internal/publish/                Publisher interface + NATS JetStream impl
  internal/ws/                     Conn/Dialer over WebSockets (the only WS library user)
  internal/clock/ (+ clocktest/)   Clock interface, real and fake clocks
  internal/{config,metrics}/
  internal/httpserver/             /metrics and /healthz
services/detector/                 Python (uv, src layout, Python 3.13 via uv)
  src/detector/domain/             pure logic: BookStore, VWAP, fees, Opportunity lifecycle
  src/detector/ports.py            Protocols: Clock, MarketFeed, OpportunitySink, Metrics
  src/detector/service.py          DetectorService: market events → domain → sink and metrics
  src/detector/config.py           Settings (pydantic-settings)
  src/detector/adapters/           nats/ (Protobuf codec, JetStream feed), postgres/ (asyncpg repository), log sink, Prometheus, clock
  src/detector/persistence/        rows, the batch writer, and the sinks that feed it (M6)
  src/detector/main.py             composition root
  src/arbscanner/                  generated Protobuf code (`make gen`)
  tests/{unit,integration}/
deploy/
  docker-compose.yml
  ingestor.env                     ingestor configuration (`make run-ingestor`, compose)
  detector.env                     detector configuration (`make run-detector`, compose)
  migrations/                      plain SQL (dbmate)
  prometheus/  loki/  alloy/  grafana/{provisioning,dashboards}/
fixtures/contracts/                Protobuf golden files read by both services' tests
fixtures/recordings/               the generated demo recording and its expected opportunities; live captures (gitignored)
docs/  ARCHITECTURE_PRINCIPLES.md, architecture.md, adr/, images/ (README screenshots, `make screenshots`)
scripts/                           commit message check, env file loader
.githooks/                         commit-msg hook (`make hooks`)
bin/                               pinned tool binaries, downloaded by make (gitignored)
Makefile       .github/workflows/ci.yml
```

## Milestones

| Milestone | Status |
|---|---|
| M0 — Foundations | ✅ done |
| M1 — Shared contracts (Protobuf) | ✅ done |
| M2 — Go ingestor, Kraken only | ✅ done |
| M3 — Coinbase adapter, metrics, container | ✅ done |
| M4 — Python detector: pure domain | ✅ done |
| M5 — Detector wiring and end-to-end flow | ✅ done |
| M6 — Persistence (TimescaleDB) | ✅ done |
| M7 — Observability | ✅ done |
| M8 — Record and replay | ✅ done |
| M9 — Portfolio polish | ⏳ in progress |

Each feature below is a checkbox, ticked in the same change that implements it. A milestone is
done when every box, including its **Done when**, is ticked and the milestone has been reviewed.

### M0 — Foundations
- [x] Create the layout above, plus `.gitignore`, `.editorconfig`, README skeleton, and a `Makefile` with `.PHONY` targets `lint`, `test`, `up`, `down`, `gen` (kept compatible with the GNU Make 3.81 that ships with macOS; CI calls the same targets).
- [x] Go module with a hello-world `main`; `golangci-lint` config.
- [x] Python project on the Astral toolchain, all configured in `pyproject.toml`:
  - [x] **uv** installs Python 3.13 (pinned in `.python-version`) and manages dependencies, with `uv.lock` committed. CI runs `uv sync --locked`.
  - [x] **ruff** handles both linting and formatting (`ruff check`, `ruff format --check`), so there's no black/isort/flake8.
  - [x] **ty** type checks, with warnings treated as errors (`ty check --error-on-warning`).
  - [x] pytest config. Every tool runs through `uv run`, so local and CI use the same versions.
- [x] `docker-compose.yml` containing only NATS with JetStream enabled.
- [x] GitHub Actions CI: Go and Python jobs, using path filters.
- [x] **Done when:** `make lint test` passes locally and in CI, and `make up` starts NATS.

### M1 — Shared contracts (Protobuf)
- [x] `arbscanner.marketdata.v1`, with prices and quantities as **decimal strings** so there are no float errors (Python uses `Decimal`):
  - [x] `OrderBook`: the complete top `depth` levels per side (at most 100), plus a `sequence` for monitoring. Consumers replace their copy with each message.
  - [x] `Trade`: trade id, price, quantity, taker side
  - [x] exchange, canonical symbol (`BTC-USD`) and `exchange_ts` / `received_ts` / `published_ts` on each
- [x] Subject convention: `md.book.<exchange>.<symbol>`, `md.trade.<exchange>.<symbol>`.
- [x] Opportunities are *not* a wire contract: they are the detector's output and go straight to the database.
- [x] `buf lint` + `buf breaking` in CI. Generated code is committed, and CI fails if `make gen` produces a diff.
- [x] Generators are local and pinned: buf and protoc in `./bin`, `protoc-gen-go` as a `go tool`.
- [x] Golden files in `fixtures/contracts/`, written by Go and decoded by Python, prove both sides agree.
- [x] ADR-001 records the choices: Protobuf, decimal strings, the throttled top-N book, the exchange feeds used, the price / quantity / notional vocabulary, and shared memory as a possible later improvement.
- [x] **Done when:** `make lint test` passes, `make gen` leaves no diff, and the CI Protobuf, Go and Python jobs are green.

### M2 — Go ingestor, Kraken only
- [x] Interfaces:
  - [x] `MarketSource` (`Run(ctx, out chan<- Event) error`), emitting book updates and trades
  - [x] `Publisher`
  - [x] `Clock`
  - [x] `Conn`, a thin WS abstraction so tests can fake it
- [x] Kraken WS v2 (`wss://ws.kraken.com/v2`, no auth):
  - [x] `book` channel: snapshot plus updates, a local book per symbol, CRC32 checksum check over the top 10, resubscribe when it doesn't match.
  - [x] Subscribe at the smallest Kraken depth (10/25/100/500/1000) that covers `BOOK_DEPTH`, and truncate to it after each update. Kraken sends no removal for levels that fall out of range.
  - [x] `trade` channel, normalized to `Trade` (Kraken already reports the taker side).
  - [x] Decode numbers with `json.Number` so the exact digits survive (checksum and decimal strings), never `float64`.
- [x] Config from env, validated at startup:
  - [x] `BOOK_DEPTH`: levels per side, default 50, maximum 100.
  - [x] `BOOK_THROTTLE_MS`: default 50; 0 publishes on every update.
- [x] Throttle per book with a leading and a trailing edge: publish the first change at once, fold later changes inside the interval into one publish at its end. Inject the `Clock` so tests control time.
- [x] Publish only books that are in sync; nothing is published while a book resyncs.
- [x] Publish to JetStream:
  - [x] Create the streams at startup. JetStream limits apply per stream, so books and trades get one each:
    - [x] `MD_BOOKS` (`md.book.>`): one message per subject, since only the latest matters.
    - [x] `MD_TRADES` (`md.trade.>`): a short max age and a duplicate window.
  - [x] `OrderBook`s on `md.book.<ex>.<sym>`.
  - [x] `Trade`s on `md.trade.<ex>.<sym>`, with `Nats-Msg-Id` for deduplication.
- [x] Reconnect with exponential backoff and jitter. Graceful shutdown with `context` and `errgroup`.
- [x] Logging with `log/slog` in JSON, injected.
- [x] Tests: table-driven book tests (including depth truncation), checksum tests against recorded Kraken frames, throttle tests with a fake clock, adapter tests over a fake `Conn`, and `go test -race`.
- [x] **Done when:** `make lint test` passes, and `make up` + `make run-ingestor` publishes Kraken books and trades on `md.book.kraken.*` / `md.trade.kraken.*`.

### M3 — Coinbase adapter, metrics, container
- [x] Coinbase Advanced Trade WS (`wss://advanced-trade-ws.coinbase.com`, no auth; docs and live feed checked 2026-11-24):
  - [x] `level2` channel: the whole book (about 37k levels for BTC-USD) as one snapshot message of about 4 MB, then absolute `new_quantity` updates. Messages arrive on channel `l2_data`, with sides `bid` / `offer`.
  - [x] There is no checksum. `sequence_num` counts every message of the connection, across all channels, so a gap can't be traced to one book. It resets every book (`reason=sequence`) and reconnects, and the reconnect brings fresh snapshots.
  - [x] An unknown product gets no error: the subscriptions ack leaves it out. The adapter compares the last ack with what it asked for and stops on a mismatch.
  - [x] `market_trades` channel (250 ms batches). Coinbase reports the *maker's* side, so invert it to the taker side.
  - [x] `heartbeats` channel so that idle subscriptions stay open. Respect the limit of 8 connections or messages per second per IP, and send a single channel per subscribe message. Subscribe within 5 s of connecting.
  - [x] The ingestor keeps the whole book (Coinbase has no depth option) and publishes the top `BOOK_DEPTH` levels through the same throttle as Kraken.
- [x] Symbols: a canonical symbol is the Coinbase product id (`BTC-USD`); Kraken's is `BTC/USD`. `-USDC` products are aliases of the `-USD` book (except USDT-USDC and EURC-USDC), so the Coinbase adapter rejects them at startup.
- [x] **Proof of the abstraction:** Coinbase adds its adapter package, its wiring in `main.go`, and one config variable (`COINBASE_WS_URL`). `book`, `pipeline`, `throttle`, `publish` and the `exchange` interfaces did not change for it. Shared transport gained two composable pieces: an idle-timeout `Conn` decorator, now used by both adapters, and a per-dialer WebSocket read limit for the 4 MB snapshot.
- [x] Prometheus `/metrics` (on `HTTP_ADDR`, default `:8080`), all counted in the pipeline from the events, so the adapters stay metric-free:
  - [x] `updates_total{exchange,symbol}`, `books_published_total{exchange,symbol}` (their ratio shows what the throttle saves), `trades_total{exchange,symbol}`
  - [x] `resyncs_total{exchange,symbol,reason}`: one counter for every out-of-sync reason (checksum, sequence, protocol, reconnect), instead of separate `checksum_failures_total` / `sequence_gaps_total`
  - [x] `reconnects_total{exchange}`, from an observer injected into the Reconnector
  - [x] `book_levels{exchange,symbol,side}` gauge: the size of the *local* book, carried in `BookUpdate`
  - [x] `publish_duration_seconds{kind}` histogram and `publish_errors_total{kind}`
- [x] `/healthz` (200 while NATS is connected, 503 otherwise) and an `ingestor healthcheck` subcommand for the distroless image. Multi-stage distroless Dockerfile, added to compose. `make up` builds it, and CI builds it too.
- [x] Go benchmarks for applying book updates on a Coinbase-sized book. They led to storing each side worst first, so updates near the top move almost nothing, and to a bulk `Load` for snapshots.
- [x] Found while verifying: a NATS restart drops the memory-backed `MD_BOOKS` stream. The publisher now recreates the streams when JetStream reports that no stream took a message.
- [x] **Done when:** `make lint test` passes, and `make up` shows the ingestor healthy, both exchanges on `md.book.*` / `md.trade.*`, and the counters moving on `localhost:8080/metrics`.

### M4 — Python detector: pure domain (no IO)
- [x] Ingestor keepalive, so that staleness means a lost feed and not a quiet book:
  - [x] The throttle publishes a book again, unchanged, after `BOOK_KEEPALIVE_MS` (default 1000; 0 turns it off) without a change. It gets a new `sequence` and `published_ts`.
  - [x] A book that goes out of sync stops its keepalive along with its held changes.
  - [x] The `pipeline.Throttle` interface does not change. See the M4 amendment in ADR-001.
- [x] The domain has its own types (`Book`, `Level`, `Trade`) and never imports the generated Protobuf code. The mapping from Protobuf is the M5 adapter's job.
- [x] `BookStore` holds the latest book per (exchange, symbol); each new one replaces the old. A book older than the stored one (by `published_ts`) is ignored and reported, for the M5 out-of-order counter.
- [x] Keep the recent trades per book. The last trade price of each leg goes into the opportunity as context.
- [x] Detection: for each pair of exchanges, check buying on A's asks and selling on B's bids.
  - [x] Walk the book depth to get the VWAP for a configured notional. If the published levels don't cover the notional, report insufficient liquidity rather than guessing.
  - [x] Subtract per-exchange taker fees.
  - [x] Keep the opportunity if net spread ≥ threshold in bps.
- [x] Reject books whose `published_ts` is older than `max_staleness_ms` by the injected `Clock`.
- [x] An `OpportunityTracker` state machine moves each opportunity through open → update (peak spread, quantity, notional) → close (duration).
  - [x] An opportunity is keyed by (symbol, buy exchange, sell exchange).
  - [x] It closes as soon as its net spread falls below the threshold, or a leg goes stale or lacks liquidity. There is no hysteresis.
- [x] Tests: pytest plus **hypothesis** property tests (e.g. no opportunity when books are identical; net spread decreases as fees grow; VWAP lies between the best and worst price walked). A boundary test checks that the domain imports no IO or Protobuf modules.
- [x] **Done when:** `make lint test` passes; every domain component is tested with injected fakes only; and `make up` shows an unchanged book still published about once a second (`books_published_total` rising while `updates_total` stalls).

### M5 — Detector wiring and end-to-end flow
- [x] `ports.py` Protocols (`MarketFeed`, `OpportunitySink`, `Metrics`), with a JetStream adapter (nats-py, asyncio) for `MarketFeed`. The adapter maps Protobuf to domain types and drops invalid messages, counting them:
  - [x] Books from `md.book.>`, starting from the last message per subject so a restart has every book at once.
  - [x] Trades from `md.trade.>`, also from the last message per subject, so each book's last trade price is there at once.
- [x] Composition root in `main.py`; pydantic-settings for config; structlog for JSON logs. Opportunities are logged until M6 stores them. A `DetectorService` connects the feed, the domain, the sink and the metrics. It also scans every second without a new book, so opportunities close as stale when every feed stops.
- [x] Detector config (`deploy/detector.env`, `make run-detector`): the notional to walk, threshold in bps, taker fee per exchange, and `MAX_STALENESS_MS`. That last one defaults to 3000, three ingestor keepalives. Startup fails unless at least one exchange has a taker fee, because the domain refuses to assume zero. Books and trades of an exchange without one are dropped and counted.
- [x] Prometheus metrics on `:8081/metrics`:
  - [x] `books_received_total{exchange,symbol}`, `books_out_of_order_total{exchange,symbol}` (by `published_ts`, as `BookStore.put` reports it: `sequence` restarts with the ingestor)
  - [x] detection latency histogram: `detection_duration_seconds`, store + scan + tracker per book
  - [x] `opportunities_opened_total{symbol,buy_exchange,sell_exchange}`
  - [x] end-to-end lag (`now - exchange_ts`): `end_to_end_lag_seconds{kind,exchange}`. It covers books with a new update (a keepalive keeps an old `exchange_ts`) and trades, and leaves out messages replayed from the stream.
  - [x] Also `trades_received_total{exchange,symbol}` (for M6's processing stats) and `messages_dropped_total{kind,reason}`.
- [x] Dockerfile (uv-based, non-root), added to compose after the ingestor, which creates the streams. Shell values of `TAKER_FEE_BPS`, `THRESHOLD_BPS` and `NOTIONAL` override `detector.env` for a demo.
- [x] Found while verifying:
  - [x] nats-py's ordered consumer resumes after the last stream sequence it saw. `MD_BOOKS` comes back from a NATS restart empty and numbered from 1, so the feed resubscribes when no book arrives for 5 s.
  - [x] When nats-py recreates an ordered consumer it keeps any start time, and the server rejects the request. Trades therefore start from the last message per subject rather than a start time.
  - [x] The generated `arbscanner` package has no `__init__.py`, so the wheel declares it as a namespace module.
- [x] **Done when:** `make up` streams live books and trades through Go → NATS → Python, and opportunities appear in the logs and in `opportunities_opened_total`. With real fees they are rare, so the demo is `TAKER_FEE_BPS=kraken:0,coinbase:0 THRESHOLD_BPS=-5 make up`.

### M6 — Persistence (TimescaleDB)
- [x] Migrations via a dbmate container in compose. `timescale` (`timescale/timescaledb:2.32.1-pg18`, volume `timescale-data`) and a one-shot `migrate` service (`ghcr.io/amacneil/dbmate:2.38.2`) applying `deploy/migrations/`; the detector starts once `migrate` has succeeded. `make up-deps` (replacing `up-nats`) starts NATS and the database and migrates, for `make run-*`; `make migrate` and `make psql` too. All decimals are `numeric`, never floats:
  - [x] `opportunities` table: lifecycle rows with start, end, peak bps, quantity, notional, exchanges. The domain gives an opportunity no id, so the key is the pair and `opened_at`. `closed_at` and `close_reason` are set together (a CHECK). Kept forever.
  - [x] `spread_samples` hypertable: one row per pair per second, with the outcome (`spread`, `stale`, `insufficient_liquidity`) and, for a spread, its bps, quantity, notional and VWAPs.
  - [x] `processing_stats` hypertable, for periodic rollups of books and trades received, and out-of-order books, per exchange/symbol
  - [x] Both hypertables use one-day chunks, move to the columnstore (compressed) after 1 day and are dropped after 30 days, by Timescale policies created in the migrations.
- [x] `Repository` Protocol with an asyncpg implementation; batched writes off the hot path. See [ADR-002](adr/0002-persistence.md):
  - [x] `AsyncpgRepository` (`adapters/postgres/`) upserts opportunities on their key and COPYs samples and stats, each call under a timeout. The pool opens no connection up front, so the detector starts while the database is down. `DATABASE_URL` in `detector.env`; compose points it at `timescale`.
  - [x] `BatchWriter` buffers rows per table and writes them every second in batches of up to 1000. Detection only submits and never waits. A failed write keeps its rows and backs off up to 30 s; the other tables are still written. Each table buffers at most 100,000 rows, then drops its oldest. Buffered states of one opportunity are coalesced to the latest.
  - [x] Rows come from three composed ports: `RepositoryOpportunitySink` (with the log sink behind a `FanOutSink`), a `SpreadSampler` `ScanSink` that the service hands every scan to, and `StatsRollup`, a `Metrics` decorator that counts books, trades and out-of-order books per 10 s window before passing each call on to Prometheus.
  - [x] On shutdown the open opportunities, the last samples and the current stats window are written, within 5 s.
  - [x] Metrics: `db_rows_written_total{table}`, `db_rows_dropped_total{table}`, `db_write_errors_total{table}`, `db_write_duration_seconds{table}`.
- [x] Found while verifying:
  - [x] A stopped detector leaves its open opportunities open in the table, and the next run's tracker knows nothing of them. A detector that starts now closes them at their `last_seen_at`, with `close_reason = 'detector_stopped'`.
  - [x] The tracker emits an event on a new peak, not on every observation, so a stored open opportunity's `last_seen_at` and `observations` lag. Shutdown writes the open opportunities' current state, so `detector_stopped` closes them at the right time.
- [x] [ADR-002](adr/0002-persistence.md) records the write model, sampling, failure policy, retention and precision.
- [x] **Done when:** `make up` with the demo config fills `opportunities` (open rows, then closed with a `close_reason`), `spread_samples` (one row per pair per second) and `processing_stats` (every 10 s). Stopping `timescale` for a minute keeps detection running; once it is back the buffered rows land, with no gap in the samples and nothing dropped.
- [x] Integration tests with testcontainers-python against a real Timescale container. `tests/integration/` starts the TimescaleDB and dbmate images that compose uses (read from `docker-compose.yml`), applies `deploy/migrations/`, and checks the hypertables and policies, the upsert lifecycle with exact decimals, that a closed opportunity is final, closing abandoned ones, COPY into both hypertables, a CHECK constraint, and rolling every migration back and applying it again. They are marked `integration`: `make test` leaves them out, `make test-integration` and a CI job run them.

### M7 — Observability
- [x] Prometheus scrapes both services. Prometheus `prom/prometheus:v3.16.0`, Loki `grafana/loki:3.7.11`, Alloy `grafana/alloy:v1.22.0` and Grafana `grafana/grafana-oss:13.0.2` join compose; `make up` starts them.
- [x] Grafana Alloy ships container logs to Loki. Promtail is deprecated; Alloy replaces it. It finds this project's containers through the Docker socket, labels each line with its compose `service`, and adds a `level` label to the JSON lines of the ingestor and the detector (`INFO` and `warning` become `info` and `warn`). Loki keeps 7 days.
- [x] Grafana is provisioned as code:
  - [x] datasources: Prometheus, Loki, Timescale. Timescale is read as `grafana`, a role a migration creates with `SELECT` on the three tables only, read-only transactions and a statement timeout. An integration test checks that it reads compressed chunks and can't write.
  - [x] dashboard "Pipeline health": update rates, reconnects, lag, errors
  - [x] dashboard "Market": live spreads per pair, from Timescale
  - [x] dashboard "Opportunities": table, counts, duration distribution
  - [x] a logs panel
- [x] Optionally, a couple of alert rules (feed stale, resyncs from `resyncs_total`). Prometheus rules, no Alertmanager: `ServiceDown`, `BookFeedStale`, `DetectorNoLiveBooks`, `BookResyncsFrequent`, `PublishErrors`, `DatabaseWriteFailing`, `DatabaseRowsDropped`, each with `promtool test rules` cases.
- [x] `make lint-deploy`, also in CI: `promtool check config` and the rule tests, `alloy validate` and `alloy fmt`, and a jq check that each dashboard uses only the provisioned datasources. The tools run from the images compose pins.
- [x] Found while verifying:
  - [x] `books_received_total` keeps rising with no live feed: the detector resubscribes every 5 s and gets the last stored book of each subject again. The detector-side alert counts live books with a new update (`end_to_end_lag_seconds_count{kind="book"}`) instead.
  - [x] A role belongs to the whole server, and the rollback test migrates a second database on it. The migration creates `grafana` only if it is missing, and rolling back keeps it while another database still grants it something.
  - [x] Stat panels over Prometheus use instant queries, so a stopped service shows 0 books published and no lag, not its last rate.
- [x] **Done when:** `make up` serves Grafana on `localhost:3000` with all three dashboards showing live data and logs; stopping the ingestor and `timescale` fires `ServiceDown`, `DetectorNoLiveBooks` and `DatabaseWriteFailing`, and starting them again clears every alert with nothing dropped.

### M8 — Record and replay
- [x] Record and replay raw exchange frames:
  - [x] `RECORD_FILE` (env, like the rest of the ingestor's config, rather than a `--record` flag) writes every frame read from the exchanges as NDJSON, gzipped when the name ends in `.gz`, with a `connect` entry at the start of each connection. A `Dialer` decorator records, so the adapters don't know about it. `make record` records the live feeds (about 1 MB per minute gzipped for BTC-USD) into the gitignored `fixtures/recordings/live-*`.
  - [x] `REPLAY_FILE` replays a recording at its recorded pace, or faster or slower with `REPLAY_SPEED`, in a loop. Replay sits at the transport rather than in a `MarketSource` of its own: a replay `Dialer` serves each recorded connection as a `Conn`, and the real Kraken and Coinbase adapters read it, so checksums, sequence checks, resyncs and reconnects run as they do live. One `Timeline` maps recorded time to wall time for both exchanges, so their frames stay aligned, and a `MarketSource` decorator moves exchange timestamps into the current pass, so the end-to-end lag is the recorded lag (divided by `REPLAY_SPEED`) rather than the recording's age. It also suffixes trade ids with the pass number, or JetStream's duplicate window would drop the next pass's trades.
- [x] A crafted fixture with known opportunities makes the demo and tests deterministic. `fixtures/recordings/demo.ndjson` is a 45 s BTC-USD pass generated by a Go test (`make demo-fixture`) for the real fees. Kraken and Coinbase take turns moving 1200-1700 USD away from each other, which opens three opportunities that close as `below_threshold`, `insufficient_liquidity` (Kraken's asks thin out) and `stale` (a Coinbase sequence gap, so a resync and a reconnect). The generator computes Kraken's checksums on its own, and the test replays the file through the real adapters, checking every book and reset. `demo.expected` lists the opportunities, with peaks computed by the detector's `evaluate()`.
- [x] CI e2e job (`make e2e`, `scripts/e2e.sh`):
  1. compose up in replay mode: ingestor, NATS, detector, TimescaleDB, as a separate compose project with no published ports (`deploy/docker-compose.e2e.yml`), so it runs beside a dev stack and never touches its data
  2. check that the expected opportunities exist in Postgres: every row of `demo.expected`, closed for its reason with its exact peak. It passes in about 25 s, on the first pass.
- [x] Found while verifying:
  - [x] Every pass replays the same trades, so JetStream's 2-minute duplicate window would drop the next pass's as duplicates. `Rebase` adds the pass number to trade ids.
  - [x] The replayed lag of a 25 ms recorded latency showed 8 ms. Replay waited on Go's monotonic clock while the rebased exchange timestamps are wall times, and WSL2 adjusts its wall clock. The timeline is anchored on wall time now.
- [x] Found in review:
  - [x] A recorder that was killed, or whose terminal closed, left a recording cut part-way through an entry, and the replay refused the whole file. The reader ends such a recording at its last whole entry and the replay warns. SIGHUP shuts the ingestor down cleanly.
  - [x] `RECORD_FILE` truncated an existing file. A recording is now created exclusively, and startup fails if the file exists.
  - [x] `Rebase` took the pass from the wall clock, so a replay running behind by more than the gap moved the end of a pass into the next one. Each replay `Dialer` now reports the pass of the frames it serves.
  - [x] `scripts/e2e.sh` stopped without diagnostics when a query failed; it now retries until the timeout.
- [x] [ADR-003](adr/0003-record-and-replay.md) records the design: raw frames, replay at the transport, the shared timeline, rebasing, looping, and the generated demo.
- [x] **Done when:** `make record` captures the live feeds and `REPLAY=… make up-replay` replays them with no checksum or sequence failure; `make up-replay` shows the demo's three opportunities with the real fees in Grafana, every pass, with a sub-100 ms lag; and `make e2e` passes locally and in CI.

### M9 — Portfolio polish
- [x] README: badges, pitch, demo GIF, highlights, mermaid architecture diagram, quickstart (`make up-replay` → Grafana URL), screenshots, design decisions with their ADRs. The reference material (configuration, metrics, record and replay, observability, targets) follows.
- [x] `docs/architecture.md` (overview and sequence diagrams, both services' packages, streams, timestamps, tables, failure handling, testing, an ADR index) and ADRs: [ADR-004](adr/0004-opportunity-lifecycle.md) (opportunity lifecycle) and [ADR-005](adr/0005-dependency-injection.md) (DI approach). ADR-001 already covers Protobuf and the throttled top-N book.
- [x] CI badges; benchmark results; "what I'd do next" section.
  - [x] `make bench`: Go benchmarks of the Kraken checksum, decimal parsing and the throttle, next to the book's; Python benchmarks (pytest-benchmark) of decoding a book, the VWAP walk, and a scan with its tracking. `make test` runs the Python ones once, untimed, so they can't rot.
  - [x] `make pipeline-stats`: p50/p99 of the end-to-end lag, JetStream publish latency and detection time per book, and the throughput, from the stack's Prometheus. Measured on the live feeds: on a recording the lag is the recorded one.
  - [x] README Performance: the live pipeline's numbers, the micro-benchmarks, and the book's best-first vs worst-first comparison.
  - [x] Found while measuring: on a host whose clock is behind the exchanges', every lag is negative and lands in the histogram's first bucket, so the quantiles read as a plausible 2.5 ms. `make pipeline-stats` warns when the mean lag is negative, and the README leaves out the lag measured on such a host. A lag from `received_ts` is in the next steps.
- [x] `make screenshots`: captures the three dashboards and a GIF of one demo pass on Market into `docs/images/`, from the stack on the demo recording, with Playwright and ffmpeg in containers at pinned versions.
  - [x] Found while capturing: after Docker restarted, the local stack's Grafana, Loki and Alloy came back with empty bind mounts (WSL2), so Grafana had no dashboards. `make screenshots` checks that Grafana has its three dashboards and says how to recreate it. Its GIF is built from screenshots, not a video, whose compression noise made it 15 MB instead of 0.6 MB.
- [x] Found in CI: `test_grafana_reads_every_table_and_writes_none` still raced TimescaleDB's compression policy job (`chunk … is already compressed`), since `if_not_compressed` checks before it compresses. The test now pauses the job while it compresses the chunks itself.
- [x] **Done when:** the README opens with badges, a pitch, the GIF, an architecture diagram, a quickstart and the design decisions, and has performance results and next steps; `docs/architecture.md` and ADR-004/005 exist; `make bench`, `make pipeline-stats` and `make screenshots` work; `make lint test` and CI are green.

### Stretch (optional)
- [ ] A third exchange (Binance/Bitstamp), to show adapter scalability.
- [ ] Triangular arbitrage within one exchange.
- [ ] OpenTelemetry traces across Go → NATS headers → Python.
- [ ] Shared memory instead of NATS for books when both services share a host. The ingestor writes fixed-layout books into an `mmap`'d region (seqlock slot or ring buffer) and the detector reads them with no serialization or broker hop. It only pays off with an unthrottled, unbatched feed and a detector without a GIL. See "Possible improvement" in ADR-001.
- [ ] k8s manifests / Helm chart.

## Verification (per milestone)
- `make lint test` passes: golangci-lint, `go test -race ./...`, ruff (check + format), ty, buf (lint + format), pytest.
- From M1 on: `make gen` leaves no diff, and the CI Protobuf job (lint, breaking, codegen drift) is green.
- From M5 on: `make up`, then `nats sub 'md.>'` shows book and trade traffic, the detector logs opportunities, and the counters move on `/metrics` for both services.
- From M6 on: `psql` queries on `opportunities` / `processing_stats` return rows.
- From M7 on: Grafana at `localhost:3000` shows all three dashboards with live data and logs.
- From M8 on: the CI e2e job is green in replay mode.
- Every new component is checked against the ARCHITECTURE_PRINCIPLES checklist: can it be unit tested with injected fakes and no changes to the component?
