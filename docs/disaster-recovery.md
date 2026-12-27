# Market Ticker Disaster Recovery Rehearsal

Test date: 2026-12-27

## Environment

- Ubuntu development environment
- Intel Core i7-4810MQ, 8 logical CPUs
- 14 GiB RAM
- Disposable TimescaleDB PostgreSQL 16 containers
- Disposable Kafka 7.7.0 containers
- Synthetic trade events
- All six candle intervals enabled

No shared development or production databases, Kafka topics
or consumer groups were modified.

## Database restoration behind Kafka offsets

A full logical database backup was taken at committed offset 2.
Processing continued until offset 4 before restoring the older
backup into a separate database.

Results:

- Restored database checkpoint: 2
- Kafka committed offset before recovery: 4
- Unsafe startup rejected
- Controlled rewind to offset 1
- Final database and Kafka checkpoint: 4
- Four unique trades recovered
- Six correct candle intervals
- All 18 immutable outbox snapshots matched the original
- Zero lost or double-counted trades

| Operation | Duration |
|---|---:|
| Database backup | 305.44 ms |
| Database restoration | 1.54 s |
| Controlled rewind and replay | 124.54 ms |
| Total restoration and recovery | 1.68 s |

## Consumer rebalance and graceful shutdown

Two ticker consumers shared four Kafka partitions.

The test verified:

- Transition from one consumer to two consumers
- Both consumers processed trades after rebalancing
- Graceful shutdown of one consumer
- Remaining consumer recovered the backlog
- All 460 trades were processed
- All four committed partition offsets reached 115
- All six candle intervals retained correct aggregates
- Zero lost or double-counted trades

| Operation | Duration |
|---|---:|
| Second consumer join | 737.78 ms |
| First consumer shutdown | 12.75 ms |
| Shutdown and backlog recovery | 5.84 s |

## Exhausted Kafka retention

The original consumer checkpoint was 1.
The test advanced the Kafka retained start to offset 2.

The original consumer group rejected unsafe startup.
A fresh group without an explicit verified history boundary
also rejected startup.

Recovery used a separate database and consumer group with
a verified UTC midnight boundary.

Results:

- One unprocessed trade deliberately made unrecoverable
- Two retained pre-boundary records quarantined
- Two post-boundary trades processed correctly
- No incomplete pre-boundary candles persisted
- All six post-boundary candle intervals verified
- Original database and consumer checkpoint preserved
- Recovery duration: 269.36 ms

Deleted history requires an authoritative backfill source.
Without backfill, incomplete history must remain excluded.

## Preliminary recovery validation targets

| Scenario | Proposed development target | Observed result |
|---|---|---|
| Retained-history replay | Zero lost or duplicate trades | Passed |
| Unsafe startup | Reject before ingestion | Passed |
| Backlog recovery after consumer shutdown | Within 30 s for tested workload | 5.84 s |
| Small database restore and replay | Within 10 s for tested fixture | 1.68 s |
| Exhausted retention | Exclude incomplete history | Passed |
| Post-boundary trade correctness | Zero lost or duplicate trades | Passed |

These timing targets are proposed development acceptance
thresholds, not established production recovery SLAs.

## Reproduction

    go test -count=1 -tags integration ./test/integration/... \
      -run '^(TestDatabaseRestoreRecovery|TestConsumerRebalanceAndShutdown|TestExhaustedRetentionRecovery)$' \
      -v

## Limitations

The restoration test uses separate databases on the same
disposable PostgreSQL instance and existing cluster roles.

Recovery durations exclude container startup and teardown.
They do not establish production RTO or RPO guarantees.

Graceful shutdown covers the consumer worker lifecycle, not
a complete deployed application receiving SIGTERM.

Retention exhaustion is simulated through Kafka record deletion
rather than waiting for a time-based retention policy.

External reconciliation of previously published Redis, Kafka
and MinIO candle revisions requires separate verification.

No production retention policies were enabled or changed.
