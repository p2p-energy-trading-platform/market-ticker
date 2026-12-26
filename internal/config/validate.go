package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

func (c *Config) Validate() error {
	if c.ServiceName == "" || c.ServiceEnv == "" {
		return errors.New("SERVICE_NAME and SERVICE_ENV are required")
	}
	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("invalid LOG_LEVEL")
	}
	u, err := url.Parse(c.PostgresURL)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() == "" || len(u.Path) < 2 {
		return errors.New("POSTGRES_URL must specify a PostgreSQL host and database")
	}
	for key, addr := range map[string]string{"GRPC_ADDRESS": c.GRPCAddress, "METRICS_ADDRESS": c.MetricsAddress, "HEALTH_ADDRESS": c.HealthAddress, "REDIS_ADDRESS": c.RedisAddress} {
		if !validAddress(addr, key != "REDIS_ADDRESS") {
			return fmt.Errorf("invalid %s", key)
		}
	}
	if c.HotCandleCount <= 0 {
		return errors.New("HOT_CANDLE_COUNT must be positive")
	}
	if c.CandleCloseGrace < 0 {
		return errors.New("CANDLE_CLOSE_GRACE must be nonnegative")
	}
	return c.Kafka.Validate()
}

func (k KafkaConfig) Validate() error {
	if len(k.Brokers) == 0 {
		return errors.New("KAFKA_BROKER is required")
	}
	for _, addr := range k.Brokers {
		if !validAddress(addr, false) {
			return errors.New("invalid KAFKA_BROKER")
		}
	}
	if k.ClientID == "" || k.TradeConsumerGroup == "" {
		return errors.New("KAFKA_CLIENT_ID and KAFKA_TRADE_CONSUMER_GROUP are required")
	}
	if k.CandleTopic == "" || k.TradeExecutedTopic == "" || k.CandleTopic == k.TradeExecutedTopic {
		return errors.New("KAFKA_CANDLE_TOPIC and KAFKA_TRADE_EXECUTED_TOPIC must be nonempty and distinct")
	}
	switch k.SASLMechanism {
	case "":
		if k.SASLUser != "" || k.SASLPassword != "" {
			return errors.New("KAFKA_SASL_MECHANISM required with credentials")
		}
	case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
		if k.SASLUser == "" || k.SASLPassword == "" {
			return errors.New("KAFKA_SASL_USER and KAFKA_SASL_PASSWORD are required when SASL is enabled")
		}
	default:
		return errors.New("invalid KAFKA_SASL_MECHANISM")
	}
	return nil
}

func validAddress(addr string, listener bool) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || (!listener && host == "") {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}
