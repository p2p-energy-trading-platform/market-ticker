package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type ArchiveConfig struct {
	MetricsAddress string
	Kafka          KafkaConfig
	ConsumerGroup  string
	Endpoint       string
	Bucket         string
	AccessKey      string
	SecretKey      string
	Secure         bool
	ServiceEnv     string
	LogLevel       string
}

func LoadArchive() (*ArchiveConfig, error) {
	if err := godotenv.Load(".env.archive"); err != nil && !os.IsNotExist(err) {
		return nil, errors.New("cannot load .env.archive")
	}

	kafkaConfig, err := loadKafkaConfig()
	if err != nil {
		return nil, err
	}

	secure, err := strconv.ParseBool(getEnv("MINIO_ARCHIVE_SECURE", "false"))
	if err != nil {
		return nil, fmt.Errorf("invalid MINIO_ARCHIVE_SECURE: %w", err)
	}

	cfg := &ArchiveConfig{
		MetricsAddress: getEnv("ARCHIVE_METRICS_ADDRESS", "127.0.0.1:9091"),
		Kafka:          kafkaConfig,
		ConsumerGroup:  getEnv("KAFKA_ARCHIVE_CONSUMER_GROUP", "market-candle-archive"),
		Endpoint:       getEnv("MINIO_ARCHIVE_ENDPOINT", "localhost:9000"),
		Bucket:         getEnv("MINIO_ARCHIVE_BUCKET", "gridx-market-candles"),
		AccessKey:      os.Getenv("MINIO_ARCHIVE_ACCESS_KEY"),
		SecretKey:      os.Getenv("MINIO_ARCHIVE_SECRET_KEY"),
		Secure:         secure,
		ServiceEnv:     getEnv("SERVICE_ENV", "development"),
		LogLevel:       getEnv("LOG_LEVEL", "info"),
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

func (c *ArchiveConfig) Validate() error {
	if err := c.Kafka.Validate(); err != nil {
		return err
	}

	if strings.TrimSpace(c.ConsumerGroup) == "" ||
		c.ConsumerGroup == c.Kafka.TradeConsumerGroup {
		return errors.New("archive requires an independent consumer group")
	}

	if !validAddress(c.MetricsAddress, true) {
		return errors.New("invalid ARCHIVE_METRICS_ADDRESS")
	}

	if !validAddress(c.Endpoint, false) {
		return errors.New("invalid MINIO_ARCHIVE_ENDPOINT")
	}

	if c.Bucket == "" || c.AccessKey == "" || c.SecretKey == "" {
		return errors.New("archive bucket and credentials are required")
	}

	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("invalid LOG_LEVEL")
	}

	return nil
}
