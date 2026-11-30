-- migrate:up

-- One row per opportunity, upserted on every lifecycle event: inserted when it opens, updated on
-- each new peak and when it closes. The domain gives an opportunity no id; a pair and the time it
-- opened identify it. Kept forever: a few rows per hour, even in the demo configuration.
--
-- close_reason is the tracker's, or detector_stopped: a detector that starts closes the rows
-- an earlier run left open, at their last_seen_at, since nothing else ever would.
--
-- price: quote currency per unit of base. quantity: base units. notional: quote currency.
-- All are exact decimals, never floats (ADR-001).
CREATE TABLE opportunities (
    symbol                text        NOT NULL,
    buy_exchange          text        NOT NULL,
    sell_exchange         text        NOT NULL,
    opened_at             timestamptz NOT NULL,
    last_seen_at          timestamptz NOT NULL,
    closed_at             timestamptz,
    close_reason          text,
    -- Scans at or above the threshold while open.
    observations          integer     NOT NULL,
    -- The scan with the highest net spread, and its trade context.
    peak_at               timestamptz NOT NULL,
    peak_net_bps          numeric     NOT NULL,
    peak_gross_bps        numeric     NOT NULL,
    quantity              numeric     NOT NULL,
    notional              numeric     NOT NULL,
    buy_vwap_price        numeric     NOT NULL,
    sell_vwap_price       numeric     NOT NULL,
    buy_last_trade_price  numeric,
    sell_last_trade_price numeric,
    -- When the detector last wrote the row.
    updated_at            timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, buy_exchange, sell_exchange, opened_at),
    CHECK ((closed_at IS NULL) = (close_reason IS NULL)),
    CHECK (close_reason IN (
        'below_threshold', 'stale', 'insufficient_liquidity', 'gone', 'detector_stopped'
    ))
);

CREATE INDEX opportunities_opened_at_idx ON opportunities (opened_at DESC);

-- migrate:down
DROP TABLE opportunities;
