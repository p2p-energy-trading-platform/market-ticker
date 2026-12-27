package kafka

import (
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/config"
)

func NewArchiveConsumer(cfg config.KafkaConfig, group string) (*kgo.Client, error) {
	if group == "" || group == cfg.TradeConsumerGroup {
		return nil, errors.New("archive requires an independent consumer group")
	}

	security, err := securityOptions(cfg)
	if err != nil {
		return nil, err
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID + "-archive"),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(cfg.CandleTopic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	}

	return kgo.NewClient(append(opts, security...)...)
}
