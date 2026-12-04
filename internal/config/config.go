package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr        string
	GRPCAddr        string
	DatabaseURL     string
	LogLevel        string
	ShutdownTimeout time.Duration

	DBMaxConns        int32
	DBMinConns        int32
	DBConnectTimeout  time.Duration
	DBQueryTimeout    time.Duration
	DBMaxConnLifetime time.Duration

	PositionCheckInterval time.Duration
	PositionStaleAfter    time.Duration
	PositionWorkers       int
	PositionQueueSize     int
	PositionBatchSize     int
	PushTransport         string
	PushHTTPURL           string
	PushGRPCAddr          string
	PushRequestTimeout    time.Duration

	BrokerBrokers        []string
	TripEventsTopic      string
	TripCommandsTopic    string
	TripCommandsDLQTopic string
	ConsumerGroup        string
}

func Load() (*Config, error) {
	cfg := &Config{
		HTTPAddr:              getEnv("HTTP_ADDR", ":8080"),
		GRPCAddr:              getEnv("GRPC_ADDR", ":9091"),
		DatabaseURL:           getEnv("DATABASE_URL", "postgres://tripgo:tripgo@localhost:22032/tripgo?sslmode=disable"),
		LogLevel:              getEnv("LOG_LEVEL", "info"),
		ShutdownTimeout:       getDurationEnv("SHUTDOWN_TIMEOUT", 10*time.Second),
		DBMaxConns:            getInt32Env("DATABASE_MAX_CONNS", 10),
		DBMinConns:            getInt32Env("DATABASE_MIN_CONNS", 2),
		DBConnectTimeout:      getDurationEnv("DATABASE_CONNECT_TIMEOUT", 5*time.Second),
		DBQueryTimeout:        getDurationEnv("DATABASE_QUERY_TIMEOUT", 3*time.Second),
		DBMaxConnLifetime:     getDurationEnv("DATABASE_MAX_CONN_LIFETIME", 30*time.Minute),
		PositionCheckInterval: getDurationEnv("POSITION_CHECK_INTERVAL", 30*time.Second),
		PositionStaleAfter:    getDurationEnv("POSITION_STALE_AFTER", 60*time.Second),
		PositionWorkers:       getIntEnv("POSITION_WORKERS", 4),
		PositionQueueSize:     getIntEnv("POSITION_QUEUE_SIZE", 100),
		PositionBatchSize:     getIntEnv("POSITION_BATCH_SIZE", 100),
		PushTransport:         strings.ToLower(getEnv("PUSH_TRANSPORT", "grpc")),
		PushHTTPURL:           getEnv("PUSH_HTTP_URL", "http://localhost:8090"),
		PushGRPCAddr:          getEnv("PUSH_GRPC_ADDR", "localhost:9095"),
		PushRequestTimeout:    getDurationEnv("PUSH_REQUEST_TIMEOUT", 1*time.Second),
		BrokerBrokers:         getSliceEnv("BROKER_BROKERS", []string{"localhost:19092"}),
		TripEventsTopic:       getEnv("TRIP_EVENTS_TOPIC", "trip.events.v1"),
		TripCommandsTopic:     getEnv("TRIP_COMMANDS_TOPIC", "trip.commands.v1"),
		TripCommandsDLQTopic:  getEnv("TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1.dlq"),
		ConsumerGroup:         getEnv("CONSUMER_GROUP", "trip-service"),
	}

	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("environment variable DATABASE_URL is required")
	}

	return cfg, nil
}

func getSliceEnv(key string, defaultVal []string) []string {
	valStr := os.Getenv(key)
	if valStr == "" {
		return defaultVal
	}
	parts := strings.Split(valStr, ",")
	res := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			res = append(res, trimmed)
		}
	}
	if len(res) == 0 {
		return defaultVal
	}
	return res
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getIntEnv(key string, defaultVal int) int {
	valStr := os.Getenv(key)
	if valStr == "" {
		return defaultVal
	}
	val, err := strconv.Atoi(valStr)
	if err != nil {
		return defaultVal
	}
	return val
}

func getInt32Env(key string, defaultVal int32) int32 {
	valStr := os.Getenv(key)
	if valStr == "" {
		return defaultVal
	}
	val, err := strconv.ParseInt(valStr, 10, 32)
	if err != nil {
		return defaultVal
	}
	return int32(val)
}

func getDurationEnv(key string, defaultVal time.Duration) time.Duration {
	valStr := os.Getenv(key)
	if valStr == "" {
		return defaultVal
	}
	val, err := time.ParseDuration(valStr)
	if err != nil {
		return defaultVal
	}
	return val
}
