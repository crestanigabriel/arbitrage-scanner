-- migrate:up

-- What the detector processed, per exchange and symbol, in windows of interval_seconds starting
-- at bucket_start. A window with no message for a pair has no row.
CREATE TABLE processing_stats (
    bucket_start       timestamptz NOT NULL,
    interval_seconds   integer     NOT NULL CHECK (interval_seconds > 0),
    exchange           text        NOT NULL,
    symbol             text        NOT NULL,
    books_received     bigint      NOT NULL,
    trades_received    bigint      NOT NULL,
    books_out_of_order bigint      NOT NULL
);

SELECT create_hypertable('processing_stats', by_range('bucket_start', INTERVAL '1 day'));

CREATE INDEX processing_stats_pair_time_idx
    ON processing_stats (exchange, symbol, bucket_start DESC);

ALTER TABLE processing_stats SET (
    timescaledb.enable_columnstore = true,
    timescaledb.segmentby = 'exchange, symbol',
    timescaledb.orderby = 'bucket_start DESC'
);
CALL add_columnstore_policy('processing_stats', after => INTERVAL '1 day');
SELECT add_retention_policy('processing_stats', drop_after => INTERVAL '30 days');

-- migrate:down
DROP TABLE processing_stats;
