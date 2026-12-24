package config

import (
	"testing"

	"github.com/joho/godotenv"
)

func TestLoad(t *testing.T) {
	env, err := godotenv.Read("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range env {
		t.Setenv(key, value)
	}
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Kafka.TradeConsumerGroup != "market-ticker-service" || cfg.HotCandleCount != 72 {
		t.Fatalf("unexpected group or cache depth")
	}
	for key, value := range map[string]string{
		"POSTGRES_URL":          "",
		"VERIFIED_HISTORY_FROM": "2026-12-20T10:00:00Z",
		"KAFKA_BROKER":          "localhost",
		"KAFKA_CANDLE_TOPIC":    cfg.Kafka.TradeExecutedTopic,
		"KAFKA_TLS":             "maybe",
		"KAFKA_SASL_MECHANISM":  "PLAIN",
		"HEALTH_ADDRESS":        ":65536",
		"HOT_CANDLE_COUNT":      "0",
		"CANDLE_CLOSE_GRACE":    "-1s",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, value)
			if _, err := Load(); err == nil {
				t.Errorf("accepted invalid %s", key)
			}
		})
	}
}
