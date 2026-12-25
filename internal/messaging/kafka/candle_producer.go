package kafka

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/config"
	"market-ticker-service/internal/domain"
)

type CandleProducer struct {
	client *kgo.Client
	topic  string
}

func NewCandleProducer(cfg config.KafkaConfig) (*CandleProducer, error) {
	security, err := securityOptions(cfg)
	if err != nil {
		return nil, err
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID + "-candle-outbox"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(15 * time.Second),
	}

	client, err := kgo.NewClient(append(opts, security...)...)
	if err != nil {
		return nil, err
	}

	return &CandleProducer{
		client: client,
		topic:  cfg.CandleTopic,
	}, nil
}

func (p *CandleProducer) Publish(
	ctx context.Context,
	candle domain.Snapshot,
) error {
	key, payload, err := EncodeClosedCandle(candle)
	if err != nil {
		return err
	}

	return p.client.ProduceSync(ctx, &kgo.Record{
		Topic: p.topic,
		Key:   key,
		Value: payload,
	}).FirstErr()
}

func (p *CandleProducer) Close() {
	p.client.Close()
}
