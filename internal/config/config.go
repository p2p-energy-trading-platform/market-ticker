package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	ServiceName      string
	ServiceEnv       string
	LogLevel         string
	PostgresURL      string
	RedisAddress     string
	GRPCAddress      string
	HealthAddress    string
	MetricsAddress   string
	Kafka            KafkaConfig
	HotCandleCount   int
	CandleCloseGrace time.Duration
	VerifiedFrom     *time.Time
}

type KafkaConfig struct {
	Brokers            []string
	ClientID           string
	TradeExecutedTopic string
	TradeConsumerGroup string
	CandleTopic        string
	TLS                bool
	SASLMechanism      string
	SASLUser           string
	SASLPassword       string
}

func Load() (*Config, error) {

	// Load local .env if present
	if err := godotenv.Load(); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("cannot load .env")
	}
	depth, err := strconv.Atoi(getEnv("HOT_CANDLE_COUNT", "72"))
	if err != nil {
		return nil, fmt.Errorf("parse HOT_CANDLE_COUNT: %w", err)
	}
	grace, err := time.ParseDuration(getEnv("CANDLE_CLOSE_GRACE", "0s"))
	if err != nil {
		return nil, fmt.Errorf("parse CANDLE_CLOSE_GRACE: %w", err)
	}

	kafkaConfig, err := loadKafkaConfig()
	if err != nil {
		return nil, err
	}

	cfg := &Config{
		HotCandleCount:   depth,
		CandleCloseGrace: grace,
		ServiceName:      getEnv("SERVICE_NAME", "market-ticker-service"),
		ServiceEnv:       getEnv("SERVICE_ENV", "development"),
		LogLevel:         getEnv("LOG_LEVEL", "info"),
		PostgresURL:      getEnv("POSTGRES_URL", ""),
		RedisAddress:     getEnv("REDIS_ADDRESS", "localhost:6379"),
		GRPCAddress:      getEnv("GRPC_ADDRESS", ":50051"),
		HealthAddress:    getEnv("HEALTH_ADDRESS", ":8080"),
		MetricsAddress:   getEnv("METRICS_ADDRESS", ":9090"),
		Kafka:            kafkaConfig,
	}

	if raw := os.Getenv("VERIFIED_HISTORY_FROM"); raw != "" {
		floor, err := time.Parse(time.RFC3339, raw)
		if err != nil || !floor.Equal(floor.UTC().Truncate(24*time.Hour)) {
			return nil, fmt.Errorf("VERIFIED_HISTORY_FROM must be a UTC midnight")
		}
		cfg.VerifiedFrom = &floor
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}

	return cfg, nil
}

func splitList(value string) []string {
	var values []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			values = append(values, item)
		}
	}
	return values
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}

func loadKafkaConfig() (KafkaConfig, error) {
	kafkaTLS, err := strconv.ParseBool(getEnv("KAFKA_TLS", "false"))
	if err != nil {
		return KafkaConfig{}, fmt.Errorf("parse KAFKA_TLS: %w", err)
	}
	return KafkaConfig{
		TradeConsumerGroup: getEnv("KAFKA_TRADE_CONSUMER_GROUP", "market-ticker-service"),
		CandleTopic:        getEnv("KAFKA_CANDLE_TOPIC", "market-candles"),
		Brokers:            splitList(getEnv("KAFKA_BROKER", "localhost:9092")),
		ClientID:           getEnv("KAFKA_CLIENT_ID", "market-ticker-service"),
		TradeExecutedTopic: getEnv("KAFKA_TRADE_EXECUTED_TOPIC", "trade.executed"),
		TLS:                kafkaTLS,
		SASLMechanism:      strings.ToUpper(strings.TrimSpace(os.Getenv("KAFKA_SASL_MECHANISM"))),
		SASLUser:           os.Getenv("KAFKA_SASL_USER"),
		SASLPassword:       os.Getenv("KAFKA_SASL_PASSWORD"),
	}, nil
}
