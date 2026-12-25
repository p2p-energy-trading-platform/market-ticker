package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/messaging/kafka"
)

const maxCandleBytes = 64 * 1024
const maxManifestBytes = 4096

var ErrNotFound = errors.New("no verified archived candle")

type ObjectStore interface {
	PutImmutable(context.Context, string, []byte, string) error
	Read(context.Context, string, int64) ([]byte, error)
	List(context.Context, string) ([]string, error)
}

type Archive struct {
	store ObjectStore
}

func NewArchive(store ObjectStore) *Archive {
	return &Archive{store: store}
}

type Manifest struct {
	SchemaVersion int    `json:"schemaVersion"`
	Interval      string `json:"interval"`
	OpenTime      string `json:"openTime"`
	Revision      int64  `json:"revision"`
	Object        string `json:"object"`
	SHA256        string `json:"sha256"`
	Bytes         int    `json:"bytes"`
}

func windowPrefix(interval domain.Interval, start time.Time) string {
	return fmt.Sprintf(
		"candles/v1/%s/%s/%d/",
		interval,
		start.UTC().Format("2006/01/02"),
		start.Unix(),
	)
}

func versionPaths(c domain.Snapshot) (string, string) {
	base := fmt.Sprintf(
		"%srevision-%d",
		windowPrefix(c.Interval, c.OpenTime),
		c.Revision,
	)

	return base + ".pb", base + ".manifest.json"
}

func manifestBytes(c domain.Snapshot, object string, payload []byte) ([]byte, error) {
	return json.Marshal(Manifest{
		SchemaVersion: 1,
		Interval:      string(c.Interval),
		OpenTime:      c.OpenTime.UTC().Format(time.RFC3339),
		Revision:      c.Revision,
		Object:        object,
		SHA256:        fmt.Sprintf("%x", sha256.Sum256(payload)),
		Bytes:         len(payload),
	})
}

// StoreRecord validates the Kafka contract before archiving anything.
func (a *Archive) StoreRecord(ctx context.Context, key, payload []byte) error {
	candle, err := kafka.DecodeClosedCandle(key, payload)
	if err != nil {
		return err
	}

	return a.Save(ctx, candle)
}

func (a *Archive) Save(ctx context.Context, c domain.Snapshot) error {
	_, payload, err := kafka.EncodeClosedCandle(c)
	if err != nil {
		return err
	}

	object, manifest := versionPaths(c)
	metadata, err := manifestBytes(c, object, payload)

	if err != nil {
		return err
	}

	// Upload the manifest last, marking completion of this logical version.
	if err := a.store.PutImmutable(ctx, object, payload, "application/x-protobuf"); err != nil {
		return err
	}

	if err := a.store.PutImmutable(ctx, manifest, metadata, "application/json"); err != nil {
		return err
	}

	return a.Verify(ctx, c)
}

// Verify compares both archived objects with the authoritative snapshot.
func (a *Archive) Verify(ctx context.Context, c domain.Snapshot) error {
	_, expected, err := kafka.EncodeClosedCandle(c)
	if err != nil {
		return err
	}

	object, manifest := versionPaths(c)

	payload, err := a.store.Read(ctx, object, maxCandleBytes)
	if err != nil {
		return err
	}

	metadata, err := a.store.Read(ctx, manifest, maxManifestBytes)
	if err != nil {
		return err
	}

	expectedMetadata, err := manifestBytes(c, object, expected)
	if err != nil {
		return err
	}

	if !bytes.Equal(payload, expected) || !bytes.Equal(metadata, expectedMetadata) {
		return fmt.Errorf("%w: %s", ErrArchiveConflict, object)
	}

	return nil
}

// Latest selects the highest completed, verified revision for a window.
func (a *Archive) Latest(
	ctx context.Context,
	interval domain.Interval,
	start time.Time,
) (domain.Snapshot, error) {
	identity := domain.Snapshot{Interval: interval, OpenTime: start}

	if interval.Duration() == 0 || !start.Equal(interval.Start(start)) {
		return domain.Snapshot{}, errors.New("invalid archive window")
	}

	prefix := windowPrefix(interval, start)
	names, err := a.store.List(ctx, prefix)
	if err != nil {
		return domain.Snapshot{}, err
	}

	for _, name := range names {
		filename := strings.TrimPrefix(name, prefix)

		if revision, ok := strings.CutPrefix(filename, "revision-"); ok {
			if value, ok := strings.CutSuffix(revision, ".manifest.json"); ok {
				number, err := strconv.ParseInt(value, 10, 64)
				if err == nil && number > identity.Revision {
					identity.Revision = number
				}
			}
		}
	}

	if identity.Revision == 0 {
		return domain.Snapshot{}, ErrNotFound
	}

	object, _ := versionPaths(identity)
	payload, err := a.store.Read(ctx, object, maxCandleBytes)

	if err != nil {
		return domain.Snapshot{}, err
	}

	candle, err := kafka.DecodeClosedCandle(kafka.CandleKey(identity), payload)

	if err != nil {
		return domain.Snapshot{}, err
	}

	if candle.Revision != identity.Revision {
		return domain.Snapshot{}, ErrArchiveConflict
	}

	if err := a.Verify(ctx, candle); err != nil {
		return domain.Snapshot{}, err
	}

	return candle, nil
}
