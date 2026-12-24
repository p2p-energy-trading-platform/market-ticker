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
