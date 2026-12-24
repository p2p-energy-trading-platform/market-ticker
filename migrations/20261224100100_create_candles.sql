-- +goose Up
CREATE TABLE market_data.candles (
    timeframe text NOT NULL CHECK (timeframe IN ('1m','5m','15m','1h','4h','1d')),
    open_time timestamptz NOT NULL,
    close_time timestamptz NOT NULL CHECK (close_time > open_time),
    open_price bigint NOT NULL,
    high_price bigint NOT NULL,
    low_price bigint NOT NULL CHECK (low_price > 0),
    close_price bigint NOT NULL,
    volume_wh bigint NOT NULL CHECK (volume_wh > 0),
    trade_count bigint NOT NULL CHECK (trade_count > 0),
    is_closed boolean NOT NULL DEFAULT false,
    revision bigint NOT NULL CHECK (revision > 0),
    first_seconds bigint NOT NULL,
    first_nanos integer NOT NULL CHECK (first_nanos BETWEEN 0 AND 999999999),
    first_trade_id uuid NOT NULL,
    last_seconds bigint NOT NULL,
    last_nanos integer NOT NULL CHECK (last_nanos BETWEEN 0 AND 999999999),
    last_trade_id uuid NOT NULL,
    PRIMARY KEY (timeframe, open_time),
    CHECK (open_price BETWEEN low_price AND high_price),
    CHECK (close_price BETWEEN low_price AND high_price)
);

SELECT create_hypertable('market_data.candles', 'open_time');

CREATE INDEX candles_due ON market_data.candles (close_time)
    WHERE NOT is_closed;

-- +goose Down
DROP TABLE market_data.candles;
