# GridX Market Ticker Service

The Market Ticker Service is the GridX Go microservice responsible for aggregating executed energy trades into market candles.

## Repository Structure

```text
market-ticker/
├── cmd/
│   ├── ticker/         # Service entry point
│   └── migrate/        # Goose migration CLI
├── internal/           # Service implementation
├── migrations/         # Embedded SQL migrations
├── test/integration/   # Integration tests
├── .env.example
├── Dockerfile
├── docker-compose.yml
└── Taskfile.yml
```

## Get the Project and Install Dependencies

From `gridx-workspace/`, run `task setup` (or `go-task setup`) if the `market-ticker/` checkout is missing. Use the Go version specified in [go.mod](go.mod) and run these commands from the workspace root.

```bash
cd market-ticker
go mod download
```

## Local Infrastructure

Install Docker with Compose and the Task runner. Set up `gridx-infra/.env` from its example file if needed. Start the shared infrastructure from `gridx-workspace/`.

```bash
task infra-up
```

The shared stack provides TimescaleDB, Kafka, and Redis.

## Configuration

From `market-ticker/`, run `cp .env.example .env` if you do not already have a local `.env`.

Use `TIMESCALE_DB`, `MARKET_TICKER_SERVICE_USER`, and `MARKET_TICKER_SERVICE_PASSWORD` from `gridx-infra/.env` for both database URLs.

- Set `POSTGRES_URL` to use `localhost` and the host port configured by `TIMESCALE_PORT`.
- Set `DOCKER_POSTGRES_URL` to use the internal address `timescaledb:5432`.

See [.env.example](.env.example) for Redis, Kafka, candle settings, and service addresses.

## Database Migrations

Run migration commands from `market-ticker/` with TimescaleDB running and `POSTGRES_URL` configured for the ticker role. The service uses the `market_data` schema.

| Action | Go command | Task shortcut |
| --- | --- | --- |
| Apply pending migrations | `go run ./cmd/migrate up` | `task db:up` |
| Check migration status | `go run ./cmd/migrate status` | `task db:status` |
| Show the current version | `go run ./cmd/migrate version` | |
| Roll back the latest migration | `go run ./cmd/migrate down` | `task db:down` |

## Run the Application Locally

### Infrastructure in Docker, Service on the Host

With the shared infrastructure running, start the service from `market-ticker/`.

```bash
go run ./cmd/ticker
```

In another terminal, check that the health endpoint returns HTTP 200.

```bash
curl --fail --include http://localhost:8080/healthz
```

### Infrastructure and Service in Docker

With the shared infrastructure running, use the service Compose file from `market-ticker/`.

```bash
docker compose up --build -d market-ticker-service
docker compose logs -f market-ticker-service
```

The service joins the shared GridX network. If you use a custom network name, set `GRIDX_NETWORK` in `.env`.

## Tests and Static Checks

Run these commands from `market-ticker/`.

```bash
go test ./...
go vet ./...
```

## Build the Go Binaries

```bash
go build -o bin/ticker ./cmd/ticker
go build -o bin/migrate ./cmd/migrate
```

## Closed Candle Archive

The ticker publishes immutable closed candle revisions from its
transactional outbox to the `market-candles` Kafka topic.

An independent Go archive consumer stores those revisions in the private
`gridx-market-candles` MinIO bucket. Archiving does not block trade ingestion
or live chart delivery.

### Archive format

- Kafka key: UTF-8 `<interval>/<UTC-start-unix-seconds>`.
- Kafka value: binary `gridx.market.v1.Candle` protobuf.
- Only closed candles and subsequent closed-candle corrections are archived.
- Each logical revision is stored separately.
- The producer reads up to 32 pending outbox records per batch.
- The archive consumer processes and commits one record at a time.

Object layout:

    candles/v1/<interval>/YYYY/MM/DD/<unix-start>/revision-<revision>.pb
    candles/v1/<interval>/YYYY/MM/DD/<unix-start>/revision-<revision>.manifest.json

The manifest contains the schema version, candle identity, revision,
object path, byte length and SHA-256 checksum.

The manifest is uploaded last. Kafka offsets are committed only after
both objects have been verified.

Conditional object creation makes identical replays idempotent.
Conflicting content for an existing revision is rejected.
Historical retrieval selects the highest completed and verified revision.

### Configuration and deployment

Provision the archive bucket, service credentials and Kafka topic using
the updated gridx-infra initialization services.

Copy `.env.archive.example` to `.env.archive` and configure the same
archive credentials used by the infrastructure. Do not commit credentials.

Start the archive consumer locally:

    go run ./cmd/archive

Or start both services through the workspace Compose configuration:

    docker compose -p gridx-infra \
      -f ../docker-compose.root.yml \
      --profile archive \
      up -d --build market-ticker-service market-candle-archive

The archive profile is optional. The archive consumer does not require
database credentials during normal operation.

### Verification and historical retrieval

Configure `ARCHIVE_POSTGRES_URL` with a database account that can read
the market_data candles and candle_outbox tables.

Verify retained archive coverage:

    go run ./cmd/archive verify

Retrieve the highest verified revision for a candle window:

    go run ./cmd/archive latest 5m 2026-12-20T10:15:00Z

Verification compares archived content against every retained outbox
revision and current closed candle. Current revisions are checked
separately, so the report counts verification operations rather than
unique archived objects.

### Retention and recovery

Kafka candle publication and archive delivery are at-least-once.
Duplicates are expected and handled by immutable revision identity.

Kafka output retention is unlimited during initial rollout.
No archive object lifecycle expiration or source database pruning is
enabled by this implementation.

Do not reduce source retention until recovery and coverage verification
have been completed. Archived candles alone cannot reconstruct trade
deduplication state.

The archive credentials permit reading and writing archive objects,
but not deletion or access to unrelated buckets. Immutability is
enforced by conditional writes in the archive application; storage
administrator access is not restricted by this mechanism.

Monitor storage growth before enabling production retention policies.


## Operational Monitoring

The ticker exposes Prometheus metrics on port 9090.
The independent archive consumer exposes metrics on port 9091.

Monitoring includes:

- Trade processing, duplicate deliveries and quarantined records.
- Kafka partition lag and offset commit failures.
- Database transaction and gRPC history request latency.
- Candle finalization delays and late corrections.
- Pending live updates, unpublished outbox revisions and overdue candles.
- Kafka publication, database acknowledgement and archive storage outcomes.
- Go runtime and process metrics.

Consumer lag and backlog measurements are sampled independently of
publication workers. Unavailable measurements are reported explicitly.

Publication and archive operation counters measure attempts, not
unique candle revisions.

The outbox enqueue timestamp migration must be applied before deploying
the updated ticker. Existing revisions with unknown enqueue timestamps
are reported separately without inventing historical ages.

The archive metrics listener is configured through
ARCHIVE_METRICS_ADDRESS. Its default local address is 127.0.0.1:9091.
The Compose configuration enables internal network scraping.

### Archive backlog age

The archive metrics endpoint additionally exposes:

| Metric | Description |
|---|---|
| archive_backlog_age_available | Whether backlog age was measured successfully. |
| archive_backlog_oldest_seconds | Age of the oldest pending partition-head Kafka record. |

The monitor samples committed consumer offsets and stable partition
end offsets. When a backlog exists, it reads the corresponding
partition-head records using a separate, directly assigned Kafka client.

The monitoring reader does not join the archive consumer group,
commit offsets, write database records or upload archive objects.

An empty backlog reports a known age of zero. Invalid timestamps,
missing records and failed measurements report availability zero
and omit the backlog age metric.

The measured age uses Kafka record timestamps and excludes time spent
waiting in the upstream transactional outbox. Outbox age is monitored
separately.
