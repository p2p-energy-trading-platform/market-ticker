package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/observability"
)

type retryProbe struct {
	record                                *kgo.Record
	persisted, commits, releases, rewinds int
}

func (p *retryProbe) PollRecords(context.Context, int) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: p.record.Topic, Partitions: []kgo.FetchPartition{{Partition: p.record.Partition, Records: []*kgo.Record{p.record}}}}}}}
}

func (p *retryProbe) AllowRebalance() { p.releases++ }

func (p *retryProbe) SetOffsets(reset map[string]map[int32]kgo.EpochOffset) {
	r := p.record
	offset := reset[r.Topic][r.Partition]
	if offset.Epoch == r.LeaderEpoch && offset.Offset == r.Offset && p.releases == p.rewinds {
		p.rewinds++
	}
}

func (p *retryProbe) CommitRecords(context.Context, ...*kgo.Record) error {
	p.commits++
	if p.commits == 1 {
		return errors.New("ack failed")
	}
	return nil
}

func (p *retryProbe) Process(_ context.Context, src domain.Source, t *domain.TradeExecution, stage, reason string) error {
	if stage != "decode" || reason == "" || t != nil || src.Offset != p.record.Offset {
		return errors.New("unexpected outcome")
	}
	p.persisted++
	if p.persisted == 1 {
		return errors.New("quarantine unavailable")
	}
	return nil
}

func TestRewindBeforeRebalance(t *testing.T) {
	probe := &retryProbe{record: &kgo.Record{Topic: "trade.executed", Value: []byte{255}, Partition: 3, Offset: 18, LeaderEpoch: 7}}
	for attempt := 1; attempt <= 3; attempt++ {
		err := poll(t.Context(), probe, probe, nil)
		if (err == nil) != (attempt == 3) || probe.releases != attempt || probe.commits != attempt-1 || probe.rewinds != min(attempt, 2) {
			t.Fatalf("attempt %d: %+v, %v", attempt, probe, err)
		}
	}
}

func TestOffsetCommitFailureMetrics(t *testing.T) {
	metrics := observability.NewMetrics()

	probe := &retryProbe{
		record: &kgo.Record{
			Topic:       "trade.executed",
			Value:       []byte{255},
			Partition:   3,
			Offset:      18,
			LeaderEpoch: 7,
		},
	}

	for attempt := 1; attempt <= 3; attempt++ {
		err := poll(t.Context(), probe, probe, metrics)

		if (err == nil) != (attempt == 3) {
			t.Fatalf("unexpected attempt result: %d %v", attempt, err)
		}
	}

	response := httptest.NewRecorder()

	metrics.Handler().ServeHTTP(
		response,
		httptest.NewRequest(http.MethodGet, "/metrics", nil),
	)

	if !strings.Contains(
		response.Body.String(),
		"ticker_offset_errors_total 1\n",
	) {
		t.Fatal("incorrect Kafka offset error metric")
	}
}
