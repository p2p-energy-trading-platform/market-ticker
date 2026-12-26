# Must satisfy the "go" directive in go.mod (currently 1.27).
ARG GO_VERSION=1.27.2

FROM golang:${GO_VERSION}-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=unknown

RUN CGO_ENABLED=0 GOOS=linux \
    go build \
    -trimpath \
    -ldflags="-s -w \
      -X main.version=${VERSION} \
      -X main.commit=${COMMIT}" \
    -o /out/ticker \
    ./cmd/ticker

RUN CGO_ENABLED=0 GOOS=linux \
    go build \
    -trimpath \
    -o /out/migrate \
    ./cmd/migrate

RUN CGO_ENABLED=0 GOOS=linux \
    go build \
    -trimpath \
    -o /out/archive \
    ./cmd/archive

FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=builder /out/ticker /ticker
COPY --from=builder /out/migrate /migrate
COPY --from=builder /out/archive /archive

EXPOSE 50051
EXPOSE 8080
EXPOSE 9090

USER nonroot:nonroot

ENTRYPOINT ["/ticker"]
