# ADR-004: Opportunities as lifecycles

- **Status:** accepted
- **Date:** 2026-12-01
- **Milestone:** M9, recording what M4 and M5 decided

## Context

The detector scans a symbol each time a book of it arrives: about 20 scans a second for BTC-USD
on two exchanges. A scan evaluates every ordered pair of exchanges and returns, for each one, a
spread after fees, a stale book, or a leg short of liquidity.

A spread above the threshold usually lasts many scans. In the demo recording, Kraken trading
above Coinbase lasts about 6 s, which is 100 or more scans of the same opportunity. So "is this
scan an opportunity" is the wrong unit:
- one record per scan inflates counts by two orders of magnitude, and depends on how often books
  arrive rather than on the market;
- it can't say how long an opportunity lasted or how good it got, which is what someone acting
  on it needs to know;
- it can't say why an opportunity ended: the market moved back, the depth went away, or a feed
  went quiet.

Two things about the inputs matter here:
- The ingestor publishes a book at most every 50 ms when it changes, and again every 1000 ms
  when it doesn't (the keepalive, ADR-001's M4 amendment). Each publish carries a new
  `published_ts`. `exchange_ts` stays that of the latest change.
- `sequence` restarts at 1 when the ingestor restarts.

## Decision

### An opportunity is a lifecycle: open, new peaks, close

`OpportunityTracker` (`domain/tracker.py`) is a state machine fed one `Scan` at a time. For each
evaluated pair it emits at most one event:

| Event     | When                                                                                     |
|-----------|------------------------------------------------------------------------------------------|
| `Opened`  | The pair has no open opportunity and its net spread is at or above `THRESHOLD_BPS`.       |
| `Updated` | The pair is open and its net spread is above the peak so far. The peak, its time and the last trade prices are replaced. |
| `Closed`  | The pair is open and this scan is not a spread at or above the threshold. The close reason says what it was instead. |

At or above the threshold without a new peak, the tracker only counts the observation and moves
`last_seen_at`, in memory, and emits nothing. Events are what the sinks see (the log, and the
database through ADR-002's writer), so their volume follows the market's changes, not the scan
rate.

The tracker is pure: no clock, no IO. The scan carries its time, so tests drive the whole
lifecycle with literal scans.

### Identity is the pair and the opening time

- A `Pair` is a symbol, a buy exchange and a sell exchange. Kraken → Coinbase and Coinbase →
  Kraken are separate pairs, and both can be open at once only if the books cross both ways,
  which never happens on a consistent market.
- A pair has at most one open opportunity. The tracker keeps them in a dict keyed by pair.
- There is no surrogate id. `(symbol, buy_exchange, sell_exchange, opened_at)` identifies a
  lifecycle in the logs and is the primary key of `opportunities` (ADR-002). A generated id
  would need the database or a random source in the domain, for nothing a key doesn't give.

### Five close reasons

| Reason                   | Produced by                                                               |
|--------------------------|---------------------------------------------------------------------------|
| `below_threshold`        | A scan prices the pair, and the net spread is under the threshold.         |
| `insufficient_liquidity` | The published levels of a leg don't cover the notional (or the quantity bought, for the sell leg). |
| `stale`                  | A leg's book is older than `MAX_STALENESS_MS` (default 3000) at scan time. |
| `gone`                   | An open pair is missing from a scan of its symbol. `BookStore` never drops a book today, so this doesn't happen; the tracker closes it rather than leaving it open forever. |
| `detector_stopped`       | Not the tracker's: the next detector run closes rows an earlier run left open (ADR-002). |

An opportunity closes at the first scan that isn't a qualifying spread, so a stale or thin leg
ends it even if the last known spread was still good. The detector never guesses a price from a
book it doesn't trust.

### No hysteresis

An opportunity opens and closes at the same threshold, with no debounce. A spread that hovers
at the threshold opens and closes many short opportunities. That was chosen over hysteresis
(open at T, close under T − h) or a minimum duration because:
- each lifecycle's start, end and duration are exactly when the spread qualified, which is what
  an executor would have seen;
- the threshold is the only knob, and `opportunities` can still be grouped afterwards by gap;
- the dashboards show the distribution of durations, where flapping is visible as a spike of
  very short ones.

### Staleness and order by `published_ts`, not `exchange_ts` or `sequence`

- **Stale:** a book is stale when `now − published_ts > MAX_STALENESS_MS`. `published_ts` is
  renewed by the keepalive, so a quiet but healthy book stays fresh, and a book whose feed is
  lost or out of sync (the ingestor drops its keepalive then) goes stale within 3 s. Using
  `exchange_ts` would make every quiet book stale.
- **Order:** `BookStore.put` ignores a book published before the stored one and the service
  counts it (`books_out_of_order_total`). `sequence` can't order books across an ingestor
  restart; `published_ts` can, with one ingestor.
- **The sweep:** scans follow books, so if every feed stops no scan happens and nothing would
  close. The service also scans every symbol once a second (`sweep_every`), which closes them as
  `stale`.

## Consequences

- An opportunity's record says how long it lasted, how good it got and when, how much it would
  have traded at the peak (quantity, notional and both VWAPs), the last trade price on each
  side, and why it ended. The Opportunities dashboard is built from exactly that.
- The demo's three opportunities per pass each end for a different reason, so the e2e check
  (ADR-003) covers every reason the tracker produces except `gone`. `detector_stopped` has its
  own integration test.
- The stored state of an open opportunity lags between events: `last_seen_at` and
  `observations` move only in memory until the next peak or the close (ADR-002).
- Without hysteresis, a spread hovering at the threshold produces many short opportunities.
  Hysteresis is listed in the README's next steps, as a second threshold that defaults to the
  first.
- The staleness rule depends on the ingestor's keepalive: with `BOOK_KEEPALIVE_MS=0`, a quiet
  book goes stale after `MAX_STALENESS_MS` and closes its opportunities. The defaults (1000 ms
  and 3000 ms) leave room for two lost keepalives.
- `published_ts` ordering assumes one ingestor per exchange and symbol, like ADR-002's one
  detector per database.
