# Market Ticker Performance Baseline

Test date: 2026-12-27

## Environment

- Ubuntu development machine
- Docker and disposable Testcontainers
- TimescaleDB PostgreSQL 16
- Kafka 7.7.0 (Confluent image)
- Redis 7 Alpine
- All six candle intervals enabled
- No production data or workspace database used

## Database and history performance

Each workload processed 1,000 trades in the same active windows,
with 72 historical records seeded for each interval.

| Workload | Trades/s | p50 commit | p95 commit | p99 commit |
|---|---:|---:|---:|---:|
| Ingestion only | 58.82 | 16.43 ms | 21.24 ms | 27.32 ms |
| Four concurrent history readers | 28.59 | 33.41 ms | 45.71 ms | 54.81 ms |

Concurrent history queries:

| Interval | p50 | p95 | p99 |
|---|---:|---:|---:|
| 1m | 2.67 ms | 3.95 ms | 5.22 ms |
| 5m | 2.70 ms | 3.96 ms | 5.15 ms |
| 15m | 2.72 ms | 4.02 ms | 5.49 ms |
| 1h | 2.75 ms | 4.07 ms | 5.49 ms |
| 4h | 2.79 ms | 4.02 ms | 5.33 ms |
| 1d | 2.83 ms | 4.11 ms | 5.30 ms |

Approximately 48,894 history requests completed during ingestion.
All six candle intervals passed correctness verification.

## Kafka and Redis performance

- Initial Kafka backlog: 1,000 records
- Drain time including committed offsets: 13.98 seconds
- Observed throughput: 71.55 trades/second
- Redis synchronization and pending-work drain: 14.17 seconds
  from consumer startup
- Individual live-delivery probes: 100
- Final processed trade count: 1,100
- Quarantined trades: 0
- Remaining live pending records: 0

| Interval | Producer-to-Redis p50 | p95 | p99 |
|---|---:|---:|---:|
| 1m | 267.58 ms | 272.81 ms | 275.02 ms |
| 5m | 273.51 ms | 281.01 ms | 283.18 ms |
| 15m | 256.99 ms | 259.81 ms | 260.35 ms |
| 1h | 264.14 ms | 268.55 ms | 269.59 ms |
| 4h | 270.47 ms | 276.89 ms | 278.24 ms |
| 1d | 260.76 ms | 264.23 ms | 265.79 ms |

Individual delivery probes were performed after backlog recovery.
They do not represent per-record delivery latency during a burst,
because intermediate candle revisions may be coalesced.

## Reproduction

    go test -count=1 -tags 'integration performance' \
      ./test/integration/... \
      -run '^TestMarketTicker(StoreLoad|KafkaRedisLoad)$' -v

## Limitations

These are preliminary development-machine measurements, not
production capacity guarantees. Maximum sustained throughput,
per-service CPU and memory usage, browser delivery latency,
reconnect performance and production recovery targets require
additional verification.

Production retention and correction horizons have not been changed.

## Hardware

- Intel Core i7-4810MQ at 2.80 GHz
- 8 logical CPUs
- 14 GiB reported RAM
- Ubuntu development environment

## Resource measurement and repeatability

| Workload | Initial run | Resource-sampled run |
|---|---:|---:|
| Ingestion only | 58.82 trades/s | 53.02 trades/s |
| Concurrent history | 28.59 trades/s | 26.78 trades/s |
| Kafka consumption | 71.55 trades/s | 69.57 trades/s |
| Kafka backlog drain | 13.98 s | 14.37 s |

| Component | Peak memory | CPU |
|---|---:|---:|
| Ticker test process | 55.57 MiB | 51.55% average |
| TimescaleDB | 142.00 MiB | 396.69% sampled peak |
| Kafka | 384.60 MiB | 241.25% sampled peak |
| Redis | 4.48 MiB | 2.29% sampled peak |

Reproduce with:

    python3 test/performance/measure_resources.py

Resource measurements include container startup and test activity.
The ticker process also includes the test harness and gRPC clients.

## Preliminary release validation targets

| Measurement | Proposed target |
|---|---|
| Direct ingestion | At least 40 trades/s |
| Ingestion with four concurrent history readers | At least 20 trades/s |
| Trade commit p95 / p99 | Below 75 ms / 100 ms |
| gRPC history p95 / p99 | Below 15 ms / 25 ms |
| Kafka backlog consumption | At least 50 trades/s |
| Drain 1,000 queued trades and synchronize Redis | Within 30 seconds |
| Producer-to-Redis p95 / p99 | Below 400 ms / 500 ms |
| Recoverable replay | Zero lost or double-counted trades |

All latency and throughput targets above were satisfied by the
development benchmark runs. Recoverable replay is verified separately
through recovery tests.

These are proposed development validation targets, not production SLAs.

## Configuration and retention

- Recent cache depth: 72 candles per interval.
- Candle close grace is configurable; the application default is 0s.
  Finalizer delay was not benchmarked in these workloads.
- Corrections remain supported for retained verified history.
- No production retention or correction expiry policy is enabled.
- Recovery targets for database restoration and exhausted Kafka
  retention must be validated in the disaster recovery rehearsal.

## Gateway performance

The corresponding API gateway benchmark is documented in:

https://github.com/p2p-energy-trading-platform/api-gateway/pull/63

The mixed gateway workload achieved 2,453.70 deliveries/s with
a worst-interval p95 latency of 10.58 ms.

The ticker and gateway benchmarks exercise separate components.
A combined real-order-to-browser workload remains part of
end-to-end release verification.
