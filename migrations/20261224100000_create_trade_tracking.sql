-- +goose Up
CREATE TABLE market_data.processed_trades (
    trade_id uuid PRIMARY KEY,
    fill jsonb NOT NULL,
    delivery_slot_start timestamptz,
    topic text NOT NULL,
    partition_id integer NOT NULL,
    record_offset bigint NOT NULL
);

CREATE TABLE market_data.processed_events (
    event_id uuid PRIMARY KEY,
    trade_id uuid NOT NULL REFERENCES market_data.processed_trades
);

CREATE TABLE market_data.trade_quarantine (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    record_offset bigint NOT NULL,
    stage text NOT NULL,
    reason text NOT NULL,
    payload bytea NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    PRIMARY KEY (topic, partition_id, record_offset)
);

CREATE TABLE market_data.input_partitions (
    topic text NOT NULL,
    group_id text NOT NULL,
    partition_id integer NOT NULL,
    start_offset bigint NOT NULL,
    first_record_offset bigint,
    next_offset bigint NOT NULL CHECK (next_offset >= start_offset),
    verified_from timestamptz,
    PRIMARY KEY (topic, group_id, partition_id)
);

-- +goose Down
DROP TABLE market_data.input_partitions, market_data.trade_quarantine,
    market_data.processed_events, market_data.processed_trades;
