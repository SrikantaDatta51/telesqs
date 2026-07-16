package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds everything main.go needs to wire up the adapter, sourced from
// environment variables so it matches the .env-style convention used
// elsewhere in this org's Go tooling.
type Config struct {
	Region string

	// QueueURLs maps a logical queue name (as used by router.go's Queue
	// constants) to its SQS queue URL. Keyed by name rather than hardcoded
	// to two fields so adding a third named queue is a config change, not
	// a code change.
	QueueURLs map[Queue]string

	FlushInterval         time.Duration
	CompressionThresholdB int
	LogLevel              string
	DryRun                bool
}

// LoadConfig reads configuration from the environment. It does not validate
// AWS credentials — that's left to the SDK's default credential chain,
// which fails at first SQS call with a clear error if misconfigured.
func LoadConfig() (Config, error) {
	cfg := Config{
		Region:                envOr("AWS_DEFAULT_REGION", "us-east-1"),
		QueueURLs:             make(map[Queue]string),
		FlushInterval:         30 * time.Second,
		CompressionThresholdB: 8 * 1024,
		LogLevel:              envOr("LOG_LEVEL", "info"),
	}

	if v := os.Getenv("SQS_HEALTH_EVENTS_QUEUE_URL"); v != "" {
		cfg.QueueURLs[QueueHealthEvents] = v
	}
	if v := os.Getenv("SQS_NODE_STATUS_QUEUE_URL"); v != "" {
		cfg.QueueURLs[QueueNodeStatus] = v
	}

	if v := os.Getenv("FLUSH_INTERVAL_SECONDS"); v != "" {
		secs, err := strconv.Atoi(v)
		if err != nil {
			return cfg, fmt.Errorf("FLUSH_INTERVAL_SECONDS: %w", err)
		}
		cfg.FlushInterval = time.Duration(secs) * time.Second
	}

	if v := os.Getenv("COMPRESSION_THRESHOLD_BYTES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return cfg, fmt.Errorf("COMPRESSION_THRESHOLD_BYTES: %w", err)
		}
		cfg.CompressionThresholdB = n
	}

	if v := os.Getenv("DRY_RUN"); v != "" {
		cfg.DryRun = strings.EqualFold(v, "true") || v == "1"
	}

	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
