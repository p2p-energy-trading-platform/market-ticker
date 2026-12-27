# Market Ticker Deployment and Rollback Rehearsal

Test date: 2026-12-27

## Release versions

| Release | Commit |
|---|---|
| Previous release | ea45339 |
| Current release | 906a34e |

Both Docker images were built from their exact committed source.

The current release introduces the backward-compatible
candle_outbox.enqueued_at migration.

## Environment

- Ubuntu development machine
- Disposable TimescaleDB PostgreSQL 16
- Disposable Kafka 7.7.0
- Disposable Redis 7 Alpine
- Actual previous and current Docker release images
- All six candle intervals

No shared GridX services or databases were modified.

## Rehearsal sequence

1. Apply the previous release migrations.
2. Deploy the previous ticker release.
3. Process trades and establish durable pending publications.
4. Gracefully stop the previous release.
5. Apply the current release migrations.
6. Confirm existing offsets and pending snapshots are preserved.
7. Deploy the current release.
8. Recover the pending publications.
9. Process late corrections and establish new pending work.
10. Gracefully stop the current release.
11. Roll back to the previous application release without
    downgrading the database schema.
12. Recover pending publications and process another trade.
13. Compare durable candle aggregates, Redis snapshots and
    published Kafka candle revisions.

Only one ticker application container was active at a time.

## Results

| Measurement | Result |
|---|---|
| Image-based migration upgrade | 336.03 ms |
| Upgrade and publication recovery | 1.82 s |
| Rollback and publication recovery | 1.45 s |
| Graceful container shutdown | 154-181 ms |
| Final Kafka input checkpoint | 4 |
| Verified trades | 4 |
| Verified candle intervals | 6 |
| Final candle revision | 5 |
| Logical Kafka publication revisions | 18 |
| Remaining live pending records | 0 |
| Remaining unpublished outbox records | 0 |
| Lost or double-counted trades | 0 |

The previous release successfully resumed processing on
the upgraded database schema.

All pending immutable publication snapshots were preserved
across deployment and rollback.

## Recovery procedure

- Stop the current ticker gracefully before starting another.
- Preserve the database and existing Kafka consumer group.
- Deploy the previous compatible application image.
- Keep backward-compatible migrations applied.
- Verify gRPC readiness and committed Kafka checkpoints.
- Allow pending live updates and outbox revisions to drain.
- Compare Redis and published candle revisions against the
  durable database.
- Investigate discrepancies before enabling retention.

Do not reset consumer offsets or delete pending publications
to resolve deployment errors.

## Reproduction

Build the two release images using their exact Git commits:

- gridx-market-ticker:release-test-ea45339
- gridx-market-ticker:release-test-906a34e

Then run:

    go test -count=1 -tags 'integration rollout' \
      ./test/integration/... \
      -run '^TestRelease(MigrationCompatibility|DeploymentRollback)$' -v

## Limitations

The rehearsal uses synthetic trades and isolated containers.

Test-only database triggers simulate delayed outbox publication
and live acknowledgement failures.

MinIO archival is verified by separate archive integration
tests; this rollout rehearsal directly verifies the database,
Kafka and Redis boundaries.

Observed recovery durations are development measurements,
not production recovery guarantees.

Automated retention remains disabled.
