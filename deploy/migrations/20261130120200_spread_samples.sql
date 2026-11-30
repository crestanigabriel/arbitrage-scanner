-- migrate:up

-- The spread of every pair, sampled once per second: the last evaluation of each second. The
-- outcome says why a sample has no spread: a stale book, or too little depth for the notional.
CREATE TABLE spread_samples (
    time            timestamptz NOT NULL,
    symbol          text        NOT NULL,
    buy_exchange    text        NOT NULL,
    sell_exchange   text        NOT NULL,
    outcome         text        NOT NULL
        CHECK (outcome IN ('spread', 'stale', 'insufficient_liquidity')),
    gross_bps       numeric,
    net_bps         numeric,
    quantity        numeric,
    notional        numeric,
    buy_vwap_price  numeric,
    sell_vwap_price numeric,
    CHECK ((outcome = 'spread') = (net_bps IS NOT NULL))
);

-- One-day chunks, so that compression after a day and retention after 30 days act on whole
-- chunks close to those ages.
SELECT create_hypertable('spread_samples', by_range('time', INTERVAL '1 day'));

CREATE INDEX spread_samples_pair_time_idx
    ON spread_samples (symbol, buy_exchange, sell_exchange, time DESC);

ALTER TABLE spread_samples SET (
    timescaledb.enable_columnstore = true,
    timescaledb.segmentby = 'symbol, buy_exchange, sell_exchange',
    timescaledb.orderby = 'time DESC'
);
CALL add_columnstore_policy('spread_samples', after => INTERVAL '1 day');
SELECT add_retention_policy('spread_samples', drop_after => INTERVAL '30 days');

-- migrate:down
DROP TABLE spread_samples;
