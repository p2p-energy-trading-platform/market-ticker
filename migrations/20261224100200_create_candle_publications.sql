-- +goose Up
CREATE TABLE market_data.live_pending (
    timeframe text NOT NULL,
    open_time timestamptz NOT NULL,
    revision bigint NOT NULL,
    pending_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0,
    next_attempt timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (timeframe, open_time)
);

CREATE TABLE market_data.candle_outbox (
    timeframe text NOT NULL,
    open_time timestamptz NOT NULL,
    revision bigint NOT NULL,
    snapshot jsonb NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    next_attempt timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    PRIMARY KEY (timeframe, open_time, revision)
);
CREATE INDEX candle_outbox_unsent ON market_data.candle_outbox (next_attempt)
    WHERE published_at IS NULL;

-- Publication attempts may change. The bytes represented by a revision may not.
-- +goose StatementBegin
CREATE FUNCTION market_data.reject_snapshot_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'closed candle snapshots are immutable';
END $$;
-- +goose StatementEnd

CREATE TRIGGER immutable_candle_snapshot
BEFORE UPDATE OF timeframe, open_time, revision, snapshot ON market_data.candle_outbox
FOR EACH ROW EXECUTE FUNCTION market_data.reject_snapshot_update();

-- +goose Down
DROP TABLE market_data.candle_outbox, market_data.live_pending;
DROP FUNCTION market_data.reject_snapshot_update();
