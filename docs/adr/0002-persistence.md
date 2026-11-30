# ADR-002: Persisting opportunities, spread samples and processing stats

- **Status:** accepted
- **Date:** 2026-11-30
- **Milestone:** M6

## Context

Until M5 the detector's output existed only in its logs. M7's Grafana dashboards need SQL data:

- **Opportunities:** a table of lifecycles, their counts and their durations.
- **Market:** the spread of every pair over time, whether or not it is an opportunity.
- **Pipeline health:** what the detector processed.

ADR-001 already decided that opportunities are not a wire contract. They are a Python domain
type that the detector writes straight to TimescaleDB.

The detector's hot path is synchronous: a book arrives, its symbol is scanned, and the tracker
emits lifecycle events. With BTC-USD on two exchanges, that is about 20 scans a second. Each
scan evaluates every ordered pair of exchanges. The tracker emits an event when an opportunity
opens, reaches a new peak or closes. It emits nothing for an observation that doesn't change the
peak.

The database is a separate container, and it can be down, restarting or slow. The detector must
keep detecting through all of that.

## Decision

### Three tables, created by dbmate

- **Plain SQL migrations** in `deploy/migrations/`. A one-shot `migrate` service in compose
  (`ghcr.io/amacneil/dbmate`) applies them, and the detector starts only after it succeeds.
  Every migration has a `down` section, and the integration tests roll everything back and
  apply it again.
- **`opportunities` is a plain table.** One row holds one lifecycle. The domain gives an
  opportunity no id, so the key is the pair and `opened_at`. The table is kept forever: even
  the demo configuration opens only a few opportunities a minute.
- **`spread_samples` and `processing_stats` are hypertables** with one-day chunks:
  - Chunks move to the columnstore (compressed) after 1 day.
  - Chunks are dropped after 30 days.
  - One-day chunks let both policies act on whole chunks close to those ages.
  - Compressed data is segmented by pair, or by exchange and symbol, which is how dashboards
    filter it.
- **Every price, quantity, notional and spread is `numeric`.** The CLAUDE.md vocabulary rules
  out floats. The domain computes with up to 50 significant digits, and rows are rounded to
  20 before they are stored. That is still far beyond any price or quantity an exchange quotes.
- **Alternatives considered:**
  - **A hypertable for opportunities:** few rows, frequent updates, and a key without a natural
    time partition. Compression would get in the way of the updates.
  - **Migrations run by the detector at startup:** that ties the schema to one service. Grafana
    (M7) reads the same tables, and a separate step can fail on its own.

### Opportunities are upserted on every lifecycle event

- **Write model:**
  - `Opened` inserts the row. `Updated` (a new peak) and `Closed` update it with
    `INSERT … ON CONFLICT DO UPDATE`.
  - Open opportunities are visible live.
  - Writing the same state twice changes nothing, which makes retries safe.
- **A closed row is final:** the upsert updates only rows with `closed_at IS NULL`. A late
  write of an older state can't reopen it.
- **The stored state lags between events.** The tracker reports a new peak, not every
  observation, so an open row's `last_seen_at` and `observations` are those of its latest
  event. The closed row has the exact final values.
- **Restarts:** a detector that stops leaves its open rows open, and the next run's tracker
  doesn't know them.
  - On a graceful shutdown, the detector writes every open opportunity's current state.
  - At startup it closes every open row at its `last_seen_at`, with
    `close_reason = 'detector_stopped'`.
  - This assumes one detector per database. Two would close each other's opportunities.
- **Alternative considered: insert once on close.** That gives immutable rows, but open
  opportunities would be invisible, and a crash would lose them all.

### Spread samples: one per pair and second

- **Sampling:**
  - A `SpreadSampler` keeps the last evaluation of each pair in each second and stores it.
  - The second comes from the scan's own time and is aligned to the Unix epoch.
  - The service scans every symbol at least once a second, so a sample lags by about a
    second.
- **Outcome:** each sample stores its outcome. A stale book or too little depth is recorded as
  such, with null numbers, rather than skipped.
- **Volume:** about 170k rows a day for two pairs. With compression and 30 days of retention,
  that is small.
- **Alternatives considered:**
  - **Every scan:** about 3.5M rows a day for one symbol, which grows quickly with more symbols.
  - **5 s samples:** short-lived spreads would disappear.

### Processing stats: a `Metrics` decorator

- **How it counts:**
  - `StatsRollup` wraps the Prometheus adapter and passes every call on.
  - It also counts books received, trades received and out-of-order books per exchange and
    symbol, in 10 s windows aligned to the epoch.
  - Each window that has ended becomes a row.
- **Why a decorator:** the service is unchanged, and Prometheus keeps its counters. Composition
  only, with no subclassing.

### Writes are buffered, batched and never awaited by detection

- **The hot path never waits:**
  - The service and the sinks only submit rows to a `BatchWriter`, which buffers them in memory.
  - Its `run` task writes the buffers every second, in batches of at most 1000.
  - Each database call has a 10 s timeout.
- **Writes:**
  - Opportunities go through `executemany`.
  - Samples and stats go through `COPY`, the fastest way into a hypertable.
- **Outages:**
  - A failed write keeps its rows, and the next attempt waits twice as long, up to 30 s.
  - The other tables are still written.
  - Each outage logs one warning per table and one line when writes recover.
  - `db_write_errors_total` counts each failure.
- **Bounded memory:**
  - Each table buffers at most 100,000 rows, about 14 hours of spread samples for two pairs.
  - Beyond that the oldest rows are dropped and counted in `db_rows_dropped_total`.
  - Buffered states of one opportunity are coalesced to the latest. The table keeps only the
    latest state anyway.
- **Startup and shutdown:**
  - The pool opens no connection up front, so the detector starts without its database.
  - On shutdown it writes the open opportunities, the last samples and the current stats
    window, within 5 s.
- **Alternatives considered:**
  - **Writing from the hot path:** that would make detection wait on the network and stop it
    during outages.
  - **Fail fast and let compose restart the detector:** simpler, but detection stops while the
    database is down.
  - **An unbounded buffer:** memory would grow with the length of the outage.

### Layers

- **Ports:** `Repository` and `ScanSink` are new ports in `ports.py`.
- **Application:** `detector.persistence` holds the rows, the writer and the sinks. It does no
  IO and is unit-tested with fakes.
- **Adapter:** `AsyncpgRepository` is the only code that knows SQL. It depends on a narrow
  `Pool` Protocol.
- **Composition root:** `main.py` wires it all.

## Consequences

- **Data for M7:** Grafana can read opportunities, spreads and processing stats with SQL.
- **Outages:** while the database is down, detection is unaffected and rows wait in memory. A
  crash during an outage loses what was buffered.
- **Duplicates:** a COPY whose commit succeeded but whose acknowledgement was lost is retried,
  and stores its samples or stats twice. That needs a connection lost at exactly that moment,
  and dashboards average or sum over time, so duplicates are not prevented.
- **Lag:** an open opportunity's `last_seen_at` and `observations` lag between events, as
  described above.
- **Startup close:** a detector that starts while the database is down cannot close the
  abandoned opportunities. They stay open until a later start reaches the database.
- **Integration tests:** `make test-integration` and a CI job run them with testcontainers. They
  use the same images as compose and apply the same migrations.
