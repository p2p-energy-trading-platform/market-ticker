//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"market-ticker-service/internal/archive"
	"market-ticker-service/internal/domain"
)

func newArchiveStore(t *testing.T) (*archive.MinIOStore, testcontainers.Container) {
	t.Helper()

	ctx := t.Context()

	container, err := testcontainers.Run(
		ctx,
		"ghcr.io/coollabsio/minio:RELEASE.2025-10-15T17-29-55Z",
		testcontainers.WithEnv(map[string]string{
			"MINIO_ROOT_USER":     "testadmin",
			"MINIO_ROOT_PASSWORD": "testpassword",
		}),
		testcontainers.WithCmd("server", "/data"),
		testcontainers.WithExposedPorts("9000/tcp"),
		testcontainers.WithWaitStrategy(
			wait.ForHTTP("/minio/health/ready").
				WithPort("9000/tcp").
				WithStartupTimeout(time.Minute),
		),
	)

	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Error(err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}

	port, err := container.MappedPort(ctx, "9000/tcp")
	if err != nil {
		t.Fatal(err)
	}

	endpoint := net.JoinHostPort(host, port.Port())

	client, err := minio.New(endpoint, &minio.Options{
		Creds: credentials.NewStaticV4("testadmin", "testpassword", ""),
	})
	if err != nil {
		t.Fatal(err)
	}

	const bucket = "gridx-market-candles-test"

	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}

	store, err := archive.NewMinIOStore(
		endpoint, "testadmin", "testpassword", bucket, false,
	)

	if err != nil {
		t.Fatal(err)
	}

	return store, container
}

type interruptedUpload struct {
	archive.ObjectStore
}

func (s interruptedUpload) PutImmutable(
	ctx context.Context,
	name string,
	data []byte,
	contentType string,
) error {
	if strings.HasSuffix(name, ".manifest.json") {
		return errors.New("simulated interrupted archive upload")
	}

	return s.ObjectStore.PutImmutable(ctx, name, data, contentType)
}

func TestArchiveImmutableRevisions(t *testing.T) {
	store, _ := newArchiveStore(t)
	ctx := t.Context()
	sink := archive.NewArchive(store)

	start := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	original := domain.Snapshot{
		Interval:   "5m",
		OpenTime:   start,
		CloseTime:  start.Add(5 * time.Minute),
		Open:       4600,
		High:       4800,
		Low:        4500,
		Close:      4500,
		VolumeWh:   3700,
		TradeCount: 3,
		IsClosed:   true,
		Revision:   4,
	}

	correction := original
	correction.Revision = 5
	correction.High = 4900
	correction.VolumeWh = 4000
	correction.TradeCount = 4

	// The correction arrives before the original close.
	for _, candle := range []domain.Snapshot{
		correction, original, correction, original,
	} {
		if err := sink.Save(ctx, candle); err != nil {
			t.Fatal(err)
		}
	}

	names, err := store.List(ctx, "candles/v1/")
	if err != nil || len(names) != 4 {
		t.Fatalf("expected two revisions and two manifests: %v %v", names, err)
	}

	latest, err := sink.Latest(ctx, "5m", start)
	if err != nil || latest != correction {
		t.Fatalf("incorrect latest revision: %+v %v", latest, err)
	}

	// An identical logical revision must not accept conflicting content.
	conflict := correction
	conflict.VolumeWh += 100

	if err := sink.Save(ctx, conflict); !errors.Is(err, archive.ErrArchiveConflict) {
		t.Fatalf("expected immutable conflict, got %v", err)
	}

	if err := sink.Verify(ctx, correction); err != nil {
		t.Fatal(err)
	}

	open := original
	open.IsClosed = false

	if err := sink.Save(ctx, open); err == nil {
		t.Fatal("open candle was accepted")
	}

	// Interrupt after uploading protobuf but before uploading its manifest.
	next := correction
	next.Revision++
	next.VolumeWh += 100

	interrupted := archive.NewArchive(interruptedUpload{store})

	if err := interrupted.Save(ctx, next); err == nil {
		t.Fatal("expected upload interruption")
	}

	latest, err = sink.Latest(ctx, "5m", start)
	if err != nil || latest != correction {
		t.Fatal("incomplete revision was returned as verified")
	}

	// A retry completes the existing object without creating a duplicate.
	if err := sink.Save(ctx, next); err != nil {
		t.Fatal(err)
	}

	latest, err = sink.Latest(ctx, "5m", start)
	if err != nil || latest != next {
		t.Fatalf("archive did not recover: %+v %v", latest, err)
	}

	names, err = store.List(ctx, "candles/v1/")
	if err != nil || len(names) != 6 {
		t.Fatalf("expected exactly three verified revisions: %v %v", names, err)
	}
}
