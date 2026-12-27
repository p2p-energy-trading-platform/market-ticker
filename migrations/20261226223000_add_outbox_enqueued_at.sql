-- +goose Up
ALTER TABLE market_data.candle_outbox
    ADD COLUMN enqueued_at timestamptz;

ALTER TABLE market_data.candle_outbox
    ALTER COLUMN enqueued_at SET DEFAULT now();

-- +goose Down
ALTER TABLE market_data.candle_outbox
    DROP COLUMN enqueued_at;
