// Package config loads service configuration from the environment. Twelve-factor
// style: configuration is read once at startup, validated, and passed explicitly
// to constructors. No package reads the environment after this point.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config is the union of settings used by the api and worker binaries. Each
// binary reads the whole struct but only uses the fields relevant to it.
type Config struct {
	// Shared
	Env         string // "dev" or "production"; controls log encoding
	PostgresDSN string
	RedisAddr   string
	RedisDB     int
	// OTLPEndpoint is the OTLP/HTTP base URL for trace export (e.g.
	// http://jaeger:4318). Empty disables tracing.
	OTLPEndpoint string

	// API
	HTTPAddr string

	// Worker — address for the worker's metrics/health HTTP server.
	MetricsAddr string

	// Worker
	WorkerQueues       []string
	WorkerConcurrency  int
	HeartbeatInterval  time.Duration
	LeaseTTL           time.Duration // how long a leased job may run before reaping
	PollInterval       time.Duration // pause when a queue is empty
	WorkerHeartbeatTTL time.Duration // staleness threshold for the registry reaper
}

// Load reads configuration from the environment, applying defaults suitable for
// local development. It returns an error only for values that cannot be
// defaulted safely (none today, but the signature reserves the option).
func Load() (*Config, error) {
	c := &Config{
		Env:                getEnv("ENV", "dev"),
		PostgresDSN:        getEnv("POSTGRES_DSN", "postgres://jobq:jobq@localhost:5432/jobq?sslmode=disable"),
		RedisAddr:          getEnv("REDIS_ADDR", "localhost:6379"),
		RedisDB:            getEnvInt("REDIS_DB", 0),
		OTLPEndpoint:       getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		HTTPAddr:           getEnv("HTTP_ADDR", ":8080"),
		MetricsAddr:        getEnv("METRICS_ADDR", ":9100"),
		WorkerQueues:       getEnvList("WORKER_QUEUES", []string{"default"}),
		WorkerConcurrency:  getEnvInt("WORKER_CONCURRENCY", 5),
		HeartbeatInterval:  getEnvDuration("HEARTBEAT_INTERVAL", 5*time.Second),
		LeaseTTL:           getEnvDuration("LEASE_TTL", 30*time.Second),
		PollInterval:       getEnvDuration("POLL_INTERVAL", 500*time.Millisecond),
		WorkerHeartbeatTTL: getEnvDuration("WORKER_HEARTBEAT_TTL", 20*time.Second),
	}
	if c.WorkerConcurrency < 1 {
		return nil, fmt.Errorf("WORKER_CONCURRENCY must be >= 1")
	}
	return c, nil
}

func getEnv(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func getEnvInt(key string, def int) int {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func getEnvDuration(key string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(key); ok {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func getEnvList(key string, def []string) []string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		var out []string
		start := 0
		for i := 0; i <= len(v); i++ {
			if i == len(v) || v[i] == ',' {
				if seg := trim(v[start:i]); seg != "" {
					out = append(out, seg)
				}
				start = i + 1
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return def
}

func trim(s string) string {
	i, j := 0, len(s)
	for i < j && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	for j > i && (s[j-1] == ' ' || s[j-1] == '\t') {
		j--
	}
	return s[i:j]
}
